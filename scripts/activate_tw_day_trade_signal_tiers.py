#!/usr/bin/env python3
"""Adopt a proven closed signal projection with the existing native lease.

Only the signal representation and approved service pins change. Do not place
orders, change the schedule, erase the old inode or acknowledge synthetic data.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import urlopen
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from scripts import reload_tw_day_trade_services_if_flat as controller
from scripts.audit_tw_day_trade_restart import committed_financial_fence, mode_values
from scripts.run_tw_day_trade_simulation import _acquire_engine_lock
from stockagent.live import paper_journal as journal, paper_signal_tiering as tier
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.service_code_release import configured_release, install_drop_in, native_owner_pid, verify_frozen_source, verify_owner_namespace
from stockagent.live.tw_day_trade_service_sync import scoped_paper_journal_generations

ENGINE = "stockagent-tw-day-trade-simulation.service"
PUBLIC = "stockagent-public-dashboards.service"
TAIPEI = ZoneInfo("Asia/Taipei")


def now():
    return datetime.now(TAIPEI)


def manager(action, name, *, timeout=360):
    subprocess.run(["systemctl", action, name], timeout=timeout, check=True)


def live_api():
    with urlopen("http://127.0.0.1:8770/tw-day-trade/api/live-snapshot", timeout=15) as response:
        return json.load(response)


def _native_inputs(source):
    state = controller.read_object(source / "state.json")
    sync, bot, ack = controller.read_fresh_ack_pair(timeout_seconds=10.)
    if (not ack.get("matched") or state.get("state_revision") != sync.get("state_revision")
            or state.get("engine_run_id") != sync.get("engine_run_id")):
        raise OSError("state and unchanged Discord owner are not at one native ACK")
    plan = controller.reload_plan(state, bot, sync, now=now(), engine_only=True, events_path=source / "events.jsonl")
    if len(plan["signal_ids"]) != 8:
        raise ValueError("exact eight-mode native admission required")
    return state, sync, bot, plan


def _verify_role(release, role):
    pid = native_owner_pid(ROOT, role=role)
    return verify_owner_namespace(release, ROOT, pid, role=role)


def untouched_journals(receipt):
    names = tuple(name for name in journal.FILENAMES if name != journal.SPARSE_JOURNAL)
    return scoped_paper_journal_generations(receipt["journals"], names)


def verify_compatibility_receipt(compatibility: Path, engine_release: Path, public_release: Path):
    evidence = json.loads(compatibility.read_bytes())
    if (evidence.get("contract") != "exact_frozen_signal_tier_compatibility_v1" or evidence.get("passed") is not True
            or evidence.get("engine_release") != str(engine_release) or evidence.get("public_release") != str(public_release)
            or evidence.get("engine_sparse_append_restart_verified") is not True
            or evidence.get("public_sparse_read_and_browser_verified") is not True):
        raise ValueError("exact frozen native/public read-write/restart verification is required")


def activate(args):
    work = args.work.resolve(strict=True)
    intent, plan, source, _incoming = tier._plan(work)
    out = work / ("activation.json" if args.apply else "activation-preflight.json")
    if out.exists() or plan["state"] != "prepared_not_installed" or not source.parent.samefile(controller.STATE_PATH.parent):
        raise ValueError("unconsumed exact canonical prepared signal projection required")
    engine_release, public_release = (path.resolve(strict=True) for path in (args.engine_release, args.public_release))
    verify_compatibility_receipt(args.compatibility, engine_release, public_release)
    for release in (engine_release, public_release):
        verify_frozen_source(release, ROOT)
    tier._check_backup(plan)
    tier_admission = {"contract": "native_closed_signal_activation_v1", "state": "preflight", "observed_at": now().isoformat(),
                      "broker_orders": 0, "production_journal_records_written": 0, "reclaimed_bytes": 0,
                      "engine_release": str(engine_release), "public_release": str(public_release)}

    def record(state, **changes):
        tier_admission.update(state=state, updated_at=now().isoformat(), **changes)
        atomic_write_json(out, tier_admission, durable=True)

    with control_lease(owner="qualified-paper-service-reload", timeout_seconds=20.):
        before, _, _, restart_plan = _native_inputs(source.parent)
        engine_old, public_old = (configured_release(ROOT, role=role) for role in ("engine", "public"))
        if engine_old is None or public_old is None or tier._member(source) != tuple(plan["source_generation"]):
            raise ValueError("qualified prior pins or original signal inode changed")
        prior_engine = controller.owner(ENGINE)
        prior_public = controller.owner(PUBLIC)
        if any(value.get("ActiveState") != "active" or value.get("MainPID") in (None, "0")
               for value in (prior_engine, prior_public)):
            raise ValueError("expected active, previously verified owners")
        prior_discord = controller.owner(controller.SERVICES[0])
        capitals = {market: before["modes"][market]["initial_capital_twd"] for market in restart_plan["signal_ids"]}
        probe = controller.verify_engine_release_mode_specs(engine_release, expected_capitals=capitals)
        record("preflight_passed", previous_engine_release=str(engine_old), previous_public_release=str(public_old),
               selected_mode_count=len(capitals), engine_mode_probe=probe)
        if not args.apply:
            return tier_admission

        public_changed = engine_stopped = engine_pin_changed = False
        try:
            # Reader first; the old raw inode still serves every request.
            install_drop_in(public_release, ROOT, role="public", verification_timeout_seconds=120)
            public_changed = True
            manager("restart", PUBLIC)
            _verify_role(public_release, "public")
            if len(live_api()["modes"]) != len(capitals):
                raise OSError("new reader failed old-format eight-mode readback")
            record("public_reader_adopted_old_format_intact")

            state, _, bot, restart_plan = _native_inputs(source.parent)
            native_admission = bot.get("live_implementation_admission") or {}
            code, entry = (native_admission.get(name) for name in ("code_sha256", "entrypoint_sha256"))
            if not all(isinstance(value, str) and len(value) == 64 for value in (code, entry)):
                raise ValueError("unchanged Discord owner has no exact code admission")
            financial = committed_financial_fence(source.parent)
            protected = untouched_journals(financial)
            if financial["journals"][source.name] != plan["source_generation"]:
                raise ValueError("signal representation went stale before stop")
            record("writer_stop_requested")
            manager("stop", ENGINE, timeout=70)
            engine_stopped = True
            with _acquire_engine_lock(source.parent):
                stopped = committed_financial_fence(source.parent)
                if stopped["journals"] != financial["journals"] or mode_values(controller.read_object(source.parent / "state.json")) != mode_values(state):
                    raise OSError("a financial commit crossed the stopped cutover boundary")
                installed = tier.install_stopped(work)
                record("sparse_projection_installed_writer_stopped", installed_generation=installed["installed_generation"],
                       retained_original=installed["incoming"], native_ack_pending=True)
                install_drop_in(engine_release, ROOT, role="engine", verification_timeout_seconds=120)
                engine_pin_changed = True
            manager("start", ENGINE)
            cutoff = time.monotonic() + 150
            ack_ok = False
            while time.monotonic() < cutoff:
                try:
                    sync, bot, ack = controller.read_fresh_ack_pair(timeout_seconds=2.)
                    ack_ok = ack.get("matched") and controller.native_ready(bot, sync, restart_plan, now=now(),
                                                                            expected_code=code, expected_entrypoint=entry)
                    if ack_ok:
                        break
                except (OSError, ValueError, RuntimeError):
                    pass
                time.sleep(.4)
            if not ack_ok:
                raise TimeoutError("native after-start engine/Discord acceptance is incomplete")
            _verify_role(engine_release, "engine")
            if controller.owner(controller.SERVICES[0]) != prior_discord:
                raise OSError("unchanged original Discord owner no longer matches")
            current = committed_financial_fence(source.parent)
            if untouched_journals(current) != protected:
                raise OSError("native restart changed another journal or its immutable controls")
            if (journal._pointer(source)["head"] != installed["head"]
                    or current["journals"][source.name] != installed["installed_generation"]):
                raise OSError("native restart did not acknowledge the installed signal head/inode")
            if mode_values(controller.read_object(source.parent / "state.json")) != mode_values(state):
                raise OSError("native restart changed complete strategy position/order/account state")
            view = live_api()
            if (len(view["modes"]) != len(capitals) or view["simulation_only"] is not True
                    or view["production_order_possible"] is not False or view["state_revision"] < sync["state_revision"]):
                raise OSError("post-start reader did not verify the new eight-mode commit")
            record("native_accepted_pending_public_and_natural_append", native_ack_pending=False,
                   native_state_revision=sync["state_revision"], engine_owner=controller.owner(ENGINE),
                   public_owner=controller.owner(PUBLIC), independent_backup_retained=True)
        except BaseException as error:
            record("activation_failed", error_type=type(error).__name__, reason=str(error))
            status = json.loads(intent.read_bytes())["state"]
            if engine_stopped and status in {"install_pending", "installed_waiting_native_acceptance", "rollback_pending"}:
                manager("stop", ENGINE, timeout=70)
                with _acquire_engine_lock(source.parent):
                    tier.rollback_stopped(work)  # refuses if the new head has advanced
            if engine_pin_changed:
                install_drop_in(engine_old, ROOT, role="engine", verification_timeout_seconds=120)
            if engine_stopped or controller.owner(ENGINE).get("ActiveState") == "inactive":
                manager("start", ENGINE)
            if public_changed:
                install_drop_in(public_old, ROOT, role="public", verification_timeout_seconds=120,
                                rollback_from=public_release)
                manager("restart", PUBLIC)
            record("rolled_back_after_failed_acceptance", native_ack_pending=False)
            raise
    if public_changed and json.loads(public_release.read_bytes()).get("public_ui"):
        # Separate public/Git readback from the completed ledger cutover; an
        # external monitoring failure must never roll back a financial commit.
        from scripts.record_public_dashboard_version import observe
        from playwright.sync_api import Error as BrowserError
        try:
            result = observe(ROOT,expected=public_release)
            tier_admission["public_version_commit"] = result["commit"]
        except (BrowserError,RuntimeError,ValueError,OSError,subprocess.SubprocessError) as error:
            tier_admission["public_version_history"] = "pending_readback:"+type(error).__name__
        atomic_write_json(out,tier_admission,durable=True)
    return tier_admission


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--engine-release", type=Path, required=True)
    parser.add_argument("--public-release", type=Path, required=True)
    parser.add_argument("--compatibility", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    print(json.dumps(activate(parser.parse_args()), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
