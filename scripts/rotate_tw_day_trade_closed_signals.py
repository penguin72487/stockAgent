#!/usr/bin/env python3
"""After a proved close, independently back up only the new signal suffix and reseal it."""
from __future__ import annotations

import argparse
from datetime import datetime, time as wall_time
import json
import os
from pathlib import Path
import subprocess
import time

from downloader.artifact_io import atomic_write_json
from scripts import activate_tw_day_trade_signal_tiers as native
from scripts import reload_tw_day_trade_services_if_flat as controller
from scripts.audit_tw_day_trade_restart import committed_financial_fence, mode_values
from scripts.observe_tw_day_trade_signal_phases import EXPECTED
from scripts.run_tw_day_trade_simulation import _acquire_engine_lock
from stockagent.data_sync import workspace_volume
from stockagent.live import paper_journal as journal, paper_signal_daily_archive as archive, paper_signal_tiering as tier
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.market_status import tw_stock_day_decision
from stockagent.live.service_code_release import configured_release

ROOT = Path(__file__).resolve().parents[1]
OWNER = "closed-signal-incremental-archive"
STATE = "daily-signal-archive-status.json"
SUCCESS = "daily-signal-archive-accepted.json"


def read(path):
    return json.loads(path.read_bytes())


def moment():
    return datetime.now(native.TAIPEI)


def assert_closed(state, admission, stamp):
    if set(admission["signal_ids"]) != EXPECTED:
        raise ValueError("closed archival requires the unchanged eight-mode roster")
    blocked = closing_blockers(state, stamp)
    if blocked:
        raise ValueError("modes have no accepted same-session terminal proof: " + ", ".join(blocked))


def closing_blockers(state, stamp):
    """Cheap negative check; never substitutes for the original native admission."""
    modes = state.get("modes")
    if not isinstance(modes, dict):
        raise ValueError("paper state has no mode map")
    blocked = {}
    for name in sorted(EXPECTED):
        mode = modes.get(name)
        if not isinstance(mode, dict) or mode.get("session_date") != stamp.date().isoformat():
            blocked[name] = "missing_same_session_book"
            continue
        try:
            settled = datetime.fromisoformat(mode["closing_auction_settled_at"])
            local = settled.astimezone(native.TAIPEI) if settled.utcoffset() is not None else None
        except (KeyError, ValueError, TypeError, OverflowError):
            local = None
        if (local is None or local.date() != stamp.date()
                or local.time().replace(tzinfo=None) < wall_time(13, 30) or settled > stamp):
            blocked[name] = "missing_terminal_close_clock"
        elif (mode.get("engine_status") != "session_flat_after_exit"
              or mode.get("execution_evidence_complete") is not True):
            blocked[name] = "incomplete_execution_evidence"
        elif any(type(mode.get(k)) is not int or mode[k] for k in (
                "pending_entry_shares", "pending_entry_source_count", "pending_reduction_shares",
                "closing_auction_pending_count", "unresolved_exit_count")):
            blocked[name] = "pending_orders_or_unresolved_exits"
    return blocked


def has_no_new_suffix(pointer, plan, previous):
    """Compare accepted C heads only; a no-op is not a new E/D readback."""
    anchor = plan if previous is None else previous["backup_delta"]
    size = plan["sealed_prefix_bytes"] if previous is None else anchor["bytes"]
    return (previous is None or previous.get("state") == "accepted") and (
        pointer.get("sealed_prefix_bytes") == pointer["source_generation"][2] == size
        and pointer["head"] == anchor["head"])


def anchor_from_plan(plan, path, previous):
    if previous is not None:
        proof = previous["backup_delta"]
        if (previous.get("state") != "accepted" or proof.get("readback_without_live_source") is not True
                or archive.generation(Path(proof["archive"])) != proof["archive_generation"]
                or archive.generation(Path(proof["manifest"])) != proof["manifest_generation"]
                or archive._digest(Path(proof["manifest"])) != proof["manifest_sha256"]):
            raise OSError("last accepted independent archive anchor changed")
        return {k: proof[k] for k in ("head", "bytes", "epoch", "manifest_sha256")}
    with journal._objects(path.parent) as objects:
        node = journal._read_node(objects, plan["head"])
    if node["size_bytes"] != plan["sealed_prefix_bytes"]:
        raise ValueError("original E recovery anchor has a different logical length")
    return {"head": plan["head"], "bytes": node["size_bytes"], "epoch": node["epoch"],
            "manifest_sha256": archive._digest(Path(plan["manifest"]))}


def run(work: Path, *, apply: bool):
    _, plan, source, _original = tier._plan(work)
    if (not source.parent.samefile(controller.STATE_PATH.parent)
            or read(work / "activation.json").get("state") != "native_accepted_pending_public_and_natural_append"):
        raise ValueError("exact canonical live signal archive must already be installed")
    status, success = work / STATE, work / SUCCESS
    stamp = moment()
    attempt = {"contract": "daily_closed_paper_signal_archive_v1", "session_date": stamp.date().isoformat(),
               "simulation_only": True, "broker_orders": 0, "invocation_id": os.environ.get("INVOCATION_ID")}

    def record(state, **fields):
        attempt.update(state=state, observed_at=moment().isoformat(), **fields)
        if apply:
            atomic_write_json(status, attempt, durable=True)
        return attempt

    if not wall_time(13, 40) <= stamp.time().replace(tzinfo=None) < wall_time(23, 40):
        return record("outside_off_session_window")
    def observe_close():
        pointer = journal._pointer(source)
        if archive.generation(source) != pointer["source_generation"]:
            raise OSError("archive read is not from the exact current signal projection")
        previous = read(success) if success.is_file() else None
        if has_no_new_suffix(pointer, plan, previous):
            return pointer, previous, ("no_new_bytes", {
                "archived_through_bytes": pointer["sealed_prefix_bytes"], "backup_readback_refreshed": False})
        actual = controller.read_object(source.parent / "state.json")
        if blockers := closing_blockers(actual, stamp):
            return pointer, previous, ("waiting_terminal_proof", {"affected_modes": blockers,
                "unchanged_source_head": pointer["head"], "older_payload_bytes_read": 0})
        return pointer, previous, None

    # A negative observation only defers this tick. Don't take the engine
    # control lease, poll Discord, or touch E to reach that conclusion.
    _, _, idle = observe_close()
    if idle:
        return record(idle[0], **idle[1])
    with control_lease(owner=OWNER, timeout_seconds=1.):
        pointer, previous, idle = observe_close()
        if idle:
            return record(idle[0], **idle[1])
        # The positive route retains all native/calendar/financial and E gates.
        sealed = pointer.get("sealed_prefix_bytes", 0)
        calendar = tw_stock_day_decision(stamp.date(), observed=stamp, parquet_root=ROOT / "data_tw_public/stocks")
        if not calendar.is_session:
            return record("waiting_official_session", detail=calendar.reason)
        original, _, bot, admission = native._native_inputs(source.parent)
        assert_closed(original, admission, stamp)
        financial = committed_financial_fence(source.parent)
        if financial["journals"][source.name] != pointer["source_generation"]:
            raise OSError("archive read is not from the exact native financial commit")
        tier._check_backup(plan)
        prior = anchor_from_plan(plan, source, previous)
        anchor_root = Path(plan["archive"]).parent.parent
        delta_bytes = pointer["source_generation"][2] - prior["bytes"]
        candidate = anchor_root / ("signals-delta-" + pointer["head"]["sha256"])
        if delta_bytes <= 0 or sealed not in (prior["bytes"], pointer["source_generation"][2]):
            raise ValueError("no exact append from the previous recoverable close")
        if not apply:
            return record("eligible", delta_bytes=delta_bytes, previous_closed_bytes=prior["bytes"], head=pointer["head"])

        if sealed != prior["bytes"]:
            # The previous process completed the physical operation but not
            # the acceptance receipt. The independent E pack remains binding.
            backup = archive.verify_delta(candidate, prior)
            if backup["head"] != pointer["head"] or backup["bytes"] != sealed:
                raise OSError("interrupted reseal has no matching independent recovery delta")
            record("accepted", backup_delta=backup, native_state_revision=financial["state_revision"],
                   recovered_interrupted_acceptance=True, reclaimed_allocated_bytes=None)
            atomic_write_json(success, attempt, durable=True)
            return attempt

        release = configured_release(ROOT, role="engine")
        if release is None or not (release.parent / "source/stockagent/live/paper_signal_daily_archive.py").is_file():
            raise ValueError("native startup must already have the exact reseal recovery implementation")
        native._verify_role(release, "engine")
        workspace_volume.admit(required_bytes=delta_bytes * 2 + (64 << 20))
        backup = archive.archive_delta(source, candidate, prior, pointer=pointer)
        original, _, bot, admission = native._native_inputs(source.parent)
        assert_closed(original, admission, moment())
        financial = committed_financial_fence(source.parent)
        if financial["journals"][source.name] != pointer["source_generation"]:
            raise OSError("a new commit arrived while verifying backup; retry without modifying live data")
        untouched = native.untouched_journals(financial)
        bot_code = bot["live_implementation_admission"]
        record("stopping_native_owner", backup_delta=backup, engine_restart_owned=True)
        try:
            native.manager("stop", native.ENGINE, timeout=70)
            with _acquire_engine_lock(source.parent):
                if (committed_financial_fence(source.parent)["journals"] != financial["journals"]
                        or mode_values(controller.read_object(source.parent / "state.json")) != mode_values(original)):
                    raise OSError("account or journal changed after native stop")
                result = archive.seal_verified_projection(source, pointer, backup)
                record("resealed_waiting_for_restart", reseal=result)
        finally:
            native.manager("start", native.ENGINE, timeout=180)

        deadline = time.monotonic() + 125
        while time.monotonic() < deadline:
            try:
                sync, bot, ack = controller.read_fresh_ack_pair(timeout_seconds=2.)
                if ack.get("matched") and controller.native_ready(bot, sync, admission, now=moment(),
                    expected_code=bot_code["code_sha256"], expected_entrypoint=bot_code["entrypoint_sha256"]):
                    break
            except (OSError, TypeError, RuntimeError, ValueError):
                pass
            time.sleep(.4)
        else:
            raise OSError("same-book native restart/readback not yet accepted")
        accepted = committed_financial_fence(source.parent)
        if (native.untouched_journals(accepted) != untouched or accepted["journals"][source.name] != result["generation"]
                or mode_values(controller.read_object(source.parent / "state.json")) != mode_values(original)):
            raise OSError("native restart does not acknowledge the exact same financial book")
        record("accepted", engine_restart_owned=False, native_state_revision=sync["state_revision"], backup_delta=backup,
               raw_history_scanned_bytes=0, newly_sealed_bytes=delta_bytes,
               reclaimed_allocated_bytes=result["reclaimed_allocated_bytes"])
        atomic_write_json(success, attempt, durable=True)
        return attempt


def resume_owner(work):
    """ExecStopPost repair only if this exact maintenance invocation stopped it."""
    path = work / STATE
    invocation = os.environ.get("INVOCATION_ID")
    if invocation and path.is_file():
        status = read(path)
        if status.get("invocation_id") == invocation and status.get("engine_restart_owned") is True:
            subprocess.run(["systemctl", "start", "--no-block", native.ENGINE], check=True, timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--resume-owner", action="store_true")
    args = parser.parse_args()
    work = args.work.resolve(strict=True)
    if args.resume_owner:
        resume_owner(work)
        return 0
    try:
        result = run(work, apply=args.apply)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return 75 if result["state"] in {"waiting_terminal_proof", "waiting_official_session"} else 0
    except (OSError, RuntimeError, TypeError, ValueError, KeyError) as error:
        print(json.dumps({"state": "deferred", "reason": str(error), "observed_at": moment().isoformat()}), flush=True)
        return 75


if __name__ == "__main__":
    raise SystemExit(main())
