#!/usr/bin/env python3
"""Adopt a proven closed signal projection with the existing native lease.

Only the signal representation and approved service pins change. Do not place
orders, change the schedule, erase the old inode or acknowledge synthetic data.
"""
from __future__ import annotations

import argparse
import hashlib
from datetime import datetime
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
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
from stockagent.live.service_code_release import (
    configured_release, install_drop_in, native_owner_pid, verify_configured_bindings,
    verify_frozen_source, verify_owner_namespace,
)
from stockagent.live.paper_mode_commit import pending
from stockagent.live.tw_day_trade_service_sync import (
    SERVICE_SYNC_DURABLE_ACK_CONTRACT, paper_commit_identity, paper_journal_generations,
    scoped_paper_journal_generations,
)

ENGINE = "stockagent-tw-day-trade-simulation.service"
PUBLIC = "stockagent-public-dashboards.service"
TAIPEI = ZoneInfo("Asia/Taipei")


def now():
    return datetime.now(TAIPEI)


def manager(action, name, *, timeout=360):
    subprocess.run(["systemctl", action, name], timeout=timeout, check=True)


def live_api():
    """Require a fresh response from the local reader for both control paths.

    A retained snapshot can have the exact prior generation, revision and
    body while the durable engine acknowledgement is missing.
    """
    path = "/tw-day-trade/api/live-snapshot"
    connection = HTTPConnection("127.0.0.1", 8770, timeout=15)
    try:
        connection.request("GET", path, headers={"Cache-Control": "no-cache", "Accept": "application/json"})
        with connection.getresponse() as response:
            if response.status != 200:
                raise HTTPError("http://127.0.0.1:8770" + path, response.status,
                                "unexpected local paper reader status", response.headers, None)
            if response.headers.get("X-StockAgent-Paper-View") is not None:
                raise OSError("current paper view required for service verification")
            return json.load(response)
    finally:
        connection.close()


def _durable_marker(sync):
    # read_fresh_ack_pair has already verified the marker on disk. Legacy
    # diagnostic receipts without a durable marker cannot authorize a cutover.
    run, revision, content = paper_commit_identity(sync)
    ack = sync.get("durability_ack")
    if (not isinstance(run, str) or not run or type(revision) is not int or revision <= 0
            or type(content) is not int or content < 0 or not isinstance(ack, dict)
            or ack.get("contract") != SERVICE_SYNC_DURABLE_ACK_CONTRACT
            or not isinstance(ack.get("commit_id"), str) or not ack["commit_id"]):
        raise OSError("an exact durable service acknowledgement is required")
    return ack["commit_id"]


class _HeartbeatAdvanced(OSError):
    def __init__(self, sync):
        super().__init__("durable heartbeat advanced, repeat the observation")
        self.sync = sync


def _confirm_marker(expected, actual):
    previous, current = _durable_marker(expected), _durable_marker(actual)

    # Preserve scalar types in nested payloads (True == 1 in a dict comparison).
    def signature(sync):
        payload = {k: v for k, v in sync.items() if k != "heartbeat_at"}
        payload["durability_ack"] = {k: v for k, v in sync["durability_ack"].items() if k != "commit_id"}
        return json.dumps(payload, sort_keys=True, allow_nan=False, separators=(",", ":"))

    if signature(actual) != signature(expected):
        raise OSError("a different native commit followed local API verification")
    before, after = (row.get("heartbeat_at") for row in (expected, actual))
    if (previous == current and before == after and type(before) is type(after)
            and ("heartbeat_at" in expected) == ("heartbeat_at" in actual)):
        return
    if previous != current and isinstance(before, str) and isinstance(after, str):
        start, end = datetime.fromisoformat(before), datetime.fromisoformat(after)
        if start.tzinfo is not None and end.tzinfo is not None and end > start:
            raise _HeartbeatAdvanced(actual)
    raise OSError("unverified change to the durable heartbeat")


def _native_inputs(source):
    state = controller.read_object(source / "state.json")
    sync, bot, ack = controller.read_fresh_ack_pair(timeout_seconds=10.)
    if (ack.get("matched") is not True or state.get("state_revision") != sync.get("state_revision")
            or state.get("engine_run_id") != sync.get("engine_run_id")):
        raise OSError("state and unchanged Discord owner are not at one native ACK")
    _durable_marker(sync)
    plan = controller.reload_plan(state, bot, sync, now=now(), engine_only=True, events_path=source / "events.jsonl")
    if len(plan["signal_ids"]) != 8:
        raise ValueError("exact eight-mode native admission required")
    return state, sync, bot, plan


def _verify_role(release, role):
    pid = native_owner_pid(ROOT, role=role)
    return verify_owner_namespace(release, ROOT, pid, role=role)


OTHER_JOURNALS = tuple(name for name in journal.FILENAMES if name != journal.SPARSE_JOURNAL)


def untouched_journals(receipt):
    return scoped_paper_journal_generations(receipt["journals"], OTHER_JOURNALS)


def verify_compatibility_receipt(compatibility: Path, engine_release: Path, public_release: Path):
    evidence = json.loads(compatibility.read_bytes())
    if (evidence.get("contract") != "exact_frozen_signal_tier_compatibility_v1" or evidence.get("passed") is not True
            or evidence.get("engine_release") != str(engine_release) or evidence.get("public_release") != str(public_release)
            or evidence.get("engine_sparse_append_restart_verified") is not True
            or evidence.get("public_sparse_read_and_browser_verified") is not True):
        raise ValueError("exact frozen native/public read-write/restart verification is required")


def _owner_record(role):
    row = controller.owner(ENGINE if role == "engine" else PUBLIC)
    main, invocation = row.get("MainPID"), row.get("InvocationID")
    if (row.get("ActiveState") != "active" or not invocation or not isinstance(main, str)
            or not main.isdecimal() or int(main) <= 0):
        raise RuntimeError(f"missing active {role} invocation")
    return (invocation, int(main), native_owner_pid(ROOT, role=role)), row


def _owner(role):
    return _owner_record(role)[0]


def _require_role(role, release, owner):
    verify_configured_bindings(release, ROOT, role=role)
    if (_owner(role) != owner or _verify_role(release, role)["native_python_pid"] != owner[2]
            or _owner(role) != owner or configured_release(ROOT, role=role) != release):
        raise RuntimeError(f"{role} invocation changed during acceptance")


def _new_owner(role, release, previous):
    current = _owner(role)
    if current[0] == previous[0] or current[2] == previous[2]:
        raise RuntimeError(f"unconfirmed new {role} invocation")
    _require_role(role, release, current)
    return current


def read_starting_public(read, validate_owner, *, lose_owner=None,
                         clock=time.monotonic, retry_wait=time.sleep):
    """Start no new HTTP request past the window. Keep the per-request timeout."""
    deadline = clock() + 15.0
    pause = 0.25
    uncertain = False

    def check_identity():
        nonlocal uncertain
        try:
            validate_owner()
        except BaseException:
            uncertain = True
            if lose_owner is not None:
                lose_owner()
            raise

    def before_fetch():
        check_identity()
        if clock() >= deadline:
            raise TimeoutError("public reader startup window elapsed")

    while True:
        try:
            result = read(before_fetch=before_fetch)
        except (ConnectionRefusedError, URLError) as error:
            # A verified process may still be loading its source before listen().
            # Other transport faults keep the existing reader's retry policy.
            if (uncertain or isinstance(error, HTTPError)
                    or isinstance(error, URLError) and not isinstance(error.reason, ConnectionRefusedError)
                    or clock() + pause >= deadline):
                raise
            retry_wait(pause)
            if clock() >= deadline:
                raise
            pause = min(pause * 2, 1.0)
        else:
            check_identity()
            return result


def _reader_at(sync, signals):
    view = live_api()
    generation = hashlib.sha256(("public_paper_engine_v1:" + sync["engine_run_id"]).encode()).hexdigest()[:32]
    modes = view["modes"]
    if (not isinstance(modes, list) or len(modes) != len(signals)
            or {row["market"] for row in modes} != set(signals)
            or view.get("simulation_only") is not True or view.get("production_order_possible") is not False
            or view.get("engine_generation") != generation
            or any(type(sync.get(k)) is not int or sync[k] < 0 or type(view.get(k)) is not int
                   or view[k] != sync[k] for k in ("state_revision", "content_revision"))):
        raise OSError("reader did not confirm the exact paper commit and market roster")


def _await_ack(plan, code, entry, excluded):
    cutoff = time.monotonic() + 150
    while time.monotonic() < cutoff:
        try:
            sync, bot, ack = controller.read_fresh_ack_pair(timeout_seconds=2.)
            run = sync.get("engine_run_id")
            if (isinstance(run, str) and run and run not in excluded and ack.get("matched") is True
                    and controller.native_ready(bot, sync, plan, now=now(), expected_code=code,
                                                expected_entrypoint=entry)):
                _durable_marker(sync)
                return sync
        except (OSError, ValueError, RuntimeError):
            pass
        time.sleep(.4)
    raise TimeoutError("native after-start engine/Discord acceptance is incomplete")


class _Handoff:
    """Track confirmed invocations only while the external control lease is held."""

    def __init__(self, work, source, plan, engine_old, public_old, state, bot, restart):
        self.work, self.source, self.plan = work, source, plan
        self.engine_pin, self.public_pin = self.engine_old, self.public_old = engine_old, public_old
        self.engine, self.public = _owner("engine"), _owner("public")
        self.discord = controller.owner(controller.SERVICES[0])
        if self.discord.get("ActiveState") != "active" or not self.discord.get("InvocationID"):
            raise OSError("expected active Discord invocation")
        self.restart, self.modes = restart, mode_values(state)
        admission = bot.get("live_implementation_admission") or {}
        self.code, self.entry = (admission.get(k) for k in ("code_sha256", "entrypoint_sha256"))
        if not all(isinstance(s, str) and len(s) == 64 for s in (self.code, self.entry)):
            raise ValueError("Discord owner has no exact code admission")
        self.financial = committed_financial_fence(source.parent)
        if (self.financial["journals"][source.name] != plan["source_generation"]
                or self.financial["engine_run_id"] != restart["engine_run_id"]
                or self.financial["state_revision"] != restart["engine_state_revision"]):
            raise ValueError("commit changed before cutover")
        self.excluded = {restart["engine_run_id"]}
        self.raw = plan["source_generation"]
        self.installed = None
        self.reader_starting = False
        self.stopped = self.uncertain = False
        self._both()

    def _same_discord(self):
        if controller.owner(controller.SERVICES[0]) != self.discord:
            raise OSError("Discord owner changed")

    def _both(self):
        try:
            _require_role("public", self.public_pin, self.public)
            _require_role("engine", self.engine_pin, self.engine)
            self._same_discord()
        except BaseException:
            self.uncertain = True
            raise

    def _owners(self, *, stopped=False, target="engine"):
        """Check the action target last. Return only owner records we compared.

        While adopting a pin the old invocation intentionally still runs.
        Compare its namespace to the new release only after restart.
        """
        verified = {}
        try:
            self._same_discord()
            for role in (("public", "engine") if target == "engine" else ("engine", "public")):
                pin = self.public_pin if role == "public" else self.engine_pin
                if configured_release(ROOT, role=role) != pin:
                    raise OSError("selected release changed during handoff")
                if stopped and role == "engine":
                    unit = controller.owner(ENGINE)
                    if not self.stopped or unit.get("ActiveState") != "inactive" or unit.get("MainPID") != "0":
                        raise RuntimeError("unconfirmed engine stop")
                else:
                    actual, row = _owner_record(role)
                    if actual != (self.public if role == "public" else self.engine):
                        raise OSError("service owner changed during handoff")
                    verified[role] = row.copy()
        except BaseException:
            self.uncertain = True
            raise
        return verified

    def reader(self, release, *, rollback=False):
        self._both()
        self._owners(target="public")
        install_drop_in(release, ROOT, role="public", verification_timeout_seconds=120,
                        expected_previous=self.public_pin, rollback_from=self.public_pin if rollback else None)
        self.uncertain = True
        self.public_pin = release
        verify_configured_bindings(release, ROOT, role="public")
        self._owners(target="public")
        manager("restart", PUBLIC)
        self.public = _new_owner("public", release, self.public)
        self.uncertain = False
        self.reader_starting = True

    def _unchanged(self):
        if (pending(self.source.parent) is not None or journal._intent_path(self.source).exists()
                # An interrupted signal installation can have an enrollment marker without a head.
                # Only the signal transaction owns that window. Never relax any other journal.
                or paper_journal_generations(self.source.parent, names=OTHER_JOURNALS)
                != untouched_journals(self.financial)
                or mode_values(controller.read_object(self.source.parent / "state.json")) != self.modes):
            raise OSError("paper state or another journal crossed the cutover boundary")

    def _untouched_install(self):
        if (journal._pointer(self.source)["head"] != self.installed["head"]
                or list(tier._member(self.source)) != self.installed["installed_generation"]
                or list(tier._member(Path(self.installed["incoming"]))) != self.installed["retained_generation"]):
            raise OSError("signal history advanced or retained inode changed")

    def _current(self):
        self._unchanged()
        if self.installed:
            self._untouched_install()
        elif journal.managed(self.source) or list(tier._member(self.source)) != self.raw:
            raise OSError("original raw signal generation changed")
        fence = committed_financial_fence(self.source.parent)
        if (fence["journals"] != paper_journal_generations(self.source.parent)
                or not isinstance(fence["engine_run_id"], str) or not fence["engine_run_id"]):
            raise OSError("paper commit changed during verification")
        return fence

    def _not_running(self):
        self._owners(stopped=True)

    def stop(self):
        self._both()
        fence = self._current()
        if not self.installed and fence != self.financial:
            raise OSError("engine commit changed before stop")
        if not self.installed and self._intent() != "prepared_not_installed":
            raise OSError("unexpected transaction before writer stop")
        if self.installed and self._intent() != "installed_waiting_native_acceptance":
            raise OSError("unexpected installed transaction")
        if self.installed and fence["engine_run_id"] in self.excluded:
            raise OSError("prior engine receipt cannot authorize another stop")
        if not self.installed:
            # Initial planned stop only. Recovery has its own reversible-commit guards.
            _, _, bot, current = _native_inputs(self.source.parent)
            if current != self.restart or not controller.admitted_bot_code(bot, self.code, self.entry):
                raise OSError("control or admission changed before planned stop")
        self._owners()
        if not self.installed:
            controller.check_reload_clock(now())
        self.excluded.add(fence["engine_run_id"])
        self.uncertain = True
        manager("stop", ENGINE, timeout=70)
        self.stopped = True
        self._not_running()
        self.uncertain = False
        return fence

    def install(self, release, record):
        with _acquire_engine_lock(self.source.parent):
            self._not_running()
            if self._intent() != "prepared_not_installed" or self._current() != self.financial:
                raise OSError("a financial commit crossed the stopped cutover boundary")
            self._not_running()
            self.installed = tier.install_stopped(self.work)
            record("sparse_projection_installed_writer_stopped",
                   installed_generation=self.installed["installed_generation"],
                   retained_original=self.installed["incoming"], native_ack_pending=True)
            self._pin(release)

    def _pin(self, release):
        self._not_running()
        verify_configured_bindings(self.engine_pin, ROOT, role="engine")
        self._not_running()
        install_drop_in(release, ROOT, role="engine", verification_timeout_seconds=120,
                        expected_previous=self.engine_pin)
        self.engine_pin = release

    def start(self, generation):
        self._not_running()
        verify_frozen_source(self.engine_pin, ROOT)
        verify_configured_bindings(self.engine_pin, ROOT, role="engine")
        self._unchanged()
        if self.installed:
            self._untouched_install()
        elif journal.managed(self.source) or list(tier._member(self.source)) != generation:
            raise OSError("original raw generation not confirmed")
        self._not_running()
        self.uncertain = True
        manager("start", ENGINE)
        self.engine = _new_owner("engine", self.engine_pin, self.engine)
        self.stopped = self.uncertain = False

    def _read_public(self, sync):
        def lost():
            self.uncertain = True

        def read(*, before_fetch):
            before_fetch()
            _reader_at(sync, self.restart["signal_ids"])

        if self.reader_starting:
            read_starting_public(read, self._owners, lose_owner=lost)
            self.reader_starting = False
        else:
            _reader_at(sync, self.restart["signal_ids"])

    def _unchanged_ack(self):
        _, sync, bot, plan = _native_inputs(self.source.parent)
        if plan != self.restart or not controller.admitted_bot_code(bot, self.code, self.entry):
            raise OSError("unchanged native inputs no longer match")
        return sync

    def _confirm_ack(self, expected, *, restarted):
        # The earlier HTTP read can outlive a heartbeat, an ACK or the commit.
        if restarted:
            actual, bot, ack = controller.read_fresh_ack_pair(timeout_seconds=2.)
            if (ack.get("matched") is not True
                    or not controller.admitted_bot_code(bot, self.code, self.entry)
                    or not controller.native_ready(bot, actual, self.restart, now=now(),
                                                   expected_code=self.code, expected_entrypoint=self.entry)):
                raise OSError("native acknowledgement lost during acceptance")
        else:
            actual = self._unchanged_ack()
        _confirm_marker(expected, actual)

    def accept(self, *, restarted):
        if restarted:
            sync = _await_ack(self.restart, self.code, self.entry, self.excluded)
        else:
            sync = self._unchanged_ack()
        fence = self._current()
        if (fence["engine_run_id"] != sync["engine_run_id"] or fence["state_revision"] != sync["state_revision"]
                or not restarted and fence != self.financial):
            raise OSError("service ACK and financial commit differ")
        for repeat in (False, True):
            self._read_public(sync)
            self._both()
            if self._current() != fence:
                raise OSError("commit changed during local API verification")
            # A lost post-start ACK cannot authorize a second stop on stale evidence.
            self.uncertain = restarted
            try:
                self._confirm_ack(sync, restarted=restarted)
            except _HeartbeatAdvanced as advanced:
                if repeat:
                    raise
                self._owners()
                sync = advanced.sync
            else:
                break
        owners = self._owners()
        self.uncertain = False
        return sync["state_revision"], owners

    def _intent(self):
        _, found, source, _ = tier._plan(self.work)
        if source != self.source or any(found.get(k) != v for k, v in self.plan.items() if k != "state"):
            raise OSError("signal transaction identity changed")
        if self.installed and found != self.installed:
            raise OSError("installed transaction changed")
        tier._check_backup(found)
        return found["state"]

    def recover(self, error):
        if self.uncertain or getattr(error, "unit_rollback_verified", None) is False:
            raise RuntimeError("manager operation or pin rollback unconfirmed")
        status = self._intent()
        self._same_discord()
        _require_role("public", self.public_pin, self.public)
        verify_configured_bindings(self.engine_pin, ROOT, role="engine")
        stopped_commit = None
        if self.installed and not self.stopped:
            stopped_commit = self.stop()  # Both invocations and a still-reversible commit first.
        restart = self.stopped
        if restart:
            with _acquire_engine_lock(self.source.parent):
                self._not_running()
                self._unchanged()
                if stopped_commit is not None and self._current() != stopped_commit:
                    raise OSError("engine commit changed while stopping the candidate")
                if self._intent() != status:
                    raise OSError("signal transaction changed during recovery")
                if self.installed:
                    self._untouched_install()
                if status in {"install_pending", "installed_waiting_native_acceptance"}:
                    self._not_running()
                    restored = tier.rollback_stopped(self.work)
                    self.raw = restored["restored_raw_generation"]
                    if (restored["state"] != "rolled_back_before_new_append"
                            or self.raw[:4] != self.plan["source_generation"][:4]):
                        raise OSError("unconfirmed original signal generation")
                    self.installed = None
                elif status != "prepared_not_installed" or self._current() != self.financial:
                    raise OSError("unconfirmed stopped financial boundary")
                if self.engine_pin != self.engine_old:
                    self._pin(self.engine_old)
            self.start(self.raw)
        elif status != "prepared_not_installed" or self._current() != self.financial:
            raise OSError("unexpected signal transaction during recovery")
        self._both()
        if self.public_pin != self.public_old:
            self.reader(self.public_old, rollback=True)
        return self.accept(restarted=restart)[0]


def _apply(tx, engine_release, public_release, record):
    try:
        if tx._intent() != "prepared_not_installed":
            raise ValueError("signal transaction was consumed")
        tx.reader(public_release)
        tx.accept(restarted=False)
        record("public_reader_adopted_old_format_intact")
        record("writer_stop_requested")
        tx.stop()
        tx.install(engine_release, record)
        tx.start(None)
        revision, owners = tx.accept(restarted=True)
    except BaseException as error:
        try:
            revision = tx.recover(error)
        except Exception as recovery:
            error.add_note(f"prior service recovery unverified ({type(recovery).__name__})")
            status = "activation_failed_recovery_unverified"
            fields = dict(recovery_error=type(recovery).__name__, native_ack_pending=True,
                          service_restore_verified=False)
        else:
            status = "rolled_back_after_failed_acceptance"
            fields = dict(native_state_revision=revision, native_ack_pending=False, service_restore_verified=True)
        try:
            record(status, error_type=type(error).__name__, **fields)
        except Exception as receipt_error:
            error.add_note(f"failure receipt not confirmed ({type(receipt_error).__name__})")
        raise
    # A write error after native acceptance must not initiate a second cutover.
    record("native_accepted_pending_public_and_natural_append", native_ack_pending=False,
           native_state_revision=revision, engine_owner=owners["engine"],
           public_owner=owners["public"], independent_backup_retained=True)


def activate(args):
    work = args.work.resolve(strict=True)
    _, plan, source, _incoming = tier._plan(work)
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
        before, _, bot, restart_plan = _native_inputs(source.parent)
        engine_old, public_old = (configured_release(ROOT, role=role) for role in ("engine", "public"))
        if engine_old is None or public_old is None or tier._member(source) != tuple(plan["source_generation"]):
            raise ValueError("qualified prior pins or original signal inode changed")
        tx = _Handoff(work, source, plan, engine_old, public_old, before, bot, restart_plan)
        capitals = {market: before["modes"][market]["initial_capital_twd"] for market in restart_plan["signal_ids"]}
        probe = controller.verify_engine_release_mode_specs(engine_release, expected_capitals=capitals)
        record("preflight_passed", previous_engine_release=str(engine_old), previous_public_release=str(public_old),
               selected_mode_count=len(capitals), engine_mode_probe=probe)
        if not args.apply:
            return tier_admission

        _apply(tx, engine_release, public_release, record)
    if json.loads(public_release.read_bytes()).get("public_ui"):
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
