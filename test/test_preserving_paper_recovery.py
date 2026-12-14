"""The authorized nonflat controller must preserve data and fail closed."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
import json
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from scripts import reload_tw_day_trade_services_if_flat as controller
from stockagent.live import service_code_release as releases
from stockagent.live.completed_inference_cache import identity_digest
from stockagent.live.paper_journal import FILENAMES
from stockagent.live.tw_day_trade_service_sync import paper_journal_generations, paper_projection_generations


def test_stopped_source_proof_never_extends_the_live_engine_heartbeat_ttl():
    from test_qualified_day_trade_reload import receipts, NOW
    from datetime import timedelta
    state, bot, sync = receipts()
    now = NOW.replace(hour=20)
    bot['updated_at'] = now.isoformat()
    sync['heartbeat_at'] = (now - timedelta(hours=1)).isoformat()
    with pytest.raises(ValueError, match='stale or future'):
        controller.reload_plan(state, bot, sync, now=now, engine_only=True, preserve_open_inventory=True)
    plan = controller.reload_plan(state, bot, sync, now=now, engine_only=True,
                                  preserve_open_inventory=True, stopped_source_proven=True)
    assert plan['preserve_open_inventory'] is True
    assert sync['heartbeat_at'] == (now - timedelta(hours=1)).isoformat()
    with pytest.raises(ValueError, match='only valid'):
        controller.reload_plan(state, bot, sync, now=now, engine_only=True, stopped_source_proven=True)


@pytest.mark.parametrize("damage", [None, "audit", "mode_changed", "prefix_changed", "protected_changed", "no_ack", "plan_only"])
def test_preserving_controller_full_cutover_never_changes_original_orders_or_fills(tmp_path, monkeypatch, damage):
    from test_qualified_day_trade_reload import receipts
    state, bot, sync = receipts()
    now = datetime(2026, 11, 13, 20, 0, tzinfo=ZoneInfo("Asia/Taipei"))
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None): return now
    monkeypatch.setattr(controller, "datetime", Clock)
    state.update(state_revision=100, engine_run_id="unchanged-engine")
    state["modes"]["tw_day_trade_100m"]["initial_capital_twd"] = 100_000_000
    bot["updated_at"] = bot["engine_published_at"] = sync["published_at"] = now.isoformat()
    root = tmp_path / "paper"
    root.mkdir()
    paths = [root / n for n in ("state.json", "bot.json", "service_sync.json")]
    for path, field in zip(paths, ("STATE_PATH", "BOT_STATUS", "SYNC_PATH")):
        monkeypatch.setattr(controller, field, path)
    for name in FILENAMES:
        (root / name).write_bytes(b'{"original":"immutable"}\n')
    original_journals = {n: (root / n).read_bytes() for n in FILENAMES}
    sync["journal_generations"] = paper_journal_generations(root)
    code = [{"sha256": "qualified"}]
    bot["live_implementation_admission"] = {"code_sha256": identity_digest({"code": code}), "entrypoint_sha256": "bot"}
    for path, value in zip(paths, (state, bot, sync)):
        path.write_text(json.dumps(value))
    sync["projection_generations"] = paper_projection_generations(root)
    paths[2].write_text(json.dumps(sync))
    previous, discord, candidate = [tmp_path / n for n in ("previous.json", "discord.json", "candidate.json")]
    for path in (previous, discord, candidate): path.write_text("{}")
    monkeypatch.setattr(controller, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(releases, "configured_release", lambda _, **kw: previous if kw.get("role") == "engine" else discord)
    monkeypatch.setattr(releases, "verify_frozen_source", lambda *_: {"verified": True})
    monkeypatch.setattr(releases, "frozen_generation", lambda p: str(p))
    monkeypatch.setattr(releases, "namespace_identity", lambda *_: {"code": code, "entrypoint": {"sha256": "bot"}})
    monkeypatch.setattr(controller, "verify_engine_release_mode_specs", lambda *a, **kw: {"status": "passed"})
    drop_in = tmp_path / "drop-in.conf"
    drop_in.write_text("original pin")
    monkeypatch.setattr(releases, "ENGINE_DROP_IN", drop_in)
    owners = {name: {"ActiveState": "active", "MainPID": str(i + 100), "InvocationID": str(i)}
              for i, name in enumerate((controller.SERVICES[0], *controller.PROTECTED_SERVICES))}
    monkeypatch.setattr(controller, "owner", lambda s: deepcopy(owners[s]))
    monkeypatch.setattr(controller, "wait_for_stopped_engine", lambda: None)
    monkeypatch.setattr(releases, "native_owner_pid", lambda *a, **kw: int(owners[controller.SERVICES[1]]["MainPID"]))
    monkeypatch.setattr(controller, "_writer_observation",
                        lambda: ((101, 541), "T" if "kill" in events else "S"))
    monkeypatch.setattr(releases, "verify_owner_namespace", lambda *a, **kw: {"verified": True, "role": kw.get("role")})
    events = []
    @contextmanager
    def lease(**kwargs):
        assert kwargs["owner"] == "qualified-paper-service-preserving-recovery"
        events.append("lease_enter")
        try: yield
        finally: events.append("lease_release")
    monkeypatch.setattr(controller, "control_lease", lease)
    monkeypatch.setattr(controller, "read_service_ack_pair", lambda *a, **kw: (
        controller.read_object(paths[2]), controller.read_object(paths[1]), {"matched": True}))
    def install(*args, **kwargs):
        assert kwargs["expected_previous"] == previous
        events.append("install")
        assert owners[controller.SERVICES[1]]["ActiveState"] == "inactive"
        return {"verified": True}
    monkeypatch.setattr(releases, "install_drop_in", install)
    def audit(_release, _root, arguments, **kwargs):
        events.append("audit")
        assert owners[controller.SERVICES[1]]["ActiveState"] == "inactive"
        if damage == "audit": return SimpleNamespace(returncode=1, stdout="", stderr="rejected")
        output = arguments[arguments.index("--output") + 1]
        from pathlib import Path
        Path(output).write_text(json.dumps({"complete_mode_values_verified": True,
                                           "committed_financial_boundary_verified": True}))
        return SimpleNamespace(returncode=0, stdout="accepted", stderr="")
    monkeypatch.setattr(releases, "run_in_namespace", audit)
    def systemctl(args, **kwargs):
        assert args[0] == "systemctl" and args[-1] == controller.SERVICES[1]
        action = args[1]
        events.append(action)
        if action == "stop": owners[args[-1]]["ActiveState"] = "inactive"
        if action == "start":
            owners[args[-1]].update(ActiveState="active", MainPID="999", InvocationID="new")
            current = deepcopy(state)
            current.update(state_revision=101, engine_run_id="new-engine")
            if damage == "mode_changed": current["modes"]["tw_day_trade_100m"]["pending_reduction_orders"] = {"bad": True}
            paths[0].write_text(json.dumps(current))
            after_sync, after_bot = deepcopy(sync), deepcopy(bot)
            after_sync.update(state_revision=101, engine_run_id="new-engine")
            after_bot.update(engine_state_revision=101, engine_run_id="new-engine")
            if damage == "no_ack": after_bot["engine_run_id"] = "unchanged-engine"
            paths[1].write_text(json.dumps(after_bot))
            paths[2].write_text(json.dumps(after_sync))
            if damage == "prefix_changed": (root / "orders.jsonl").write_bytes(b'changed bytes\n')
            if damage == "protected_changed": owners[controller.SERVICES[0]]["MainPID"] = "888"
    monkeypatch.setattr(controller.subprocess, "run", systemctl)
    args = SimpleNamespace(engine_source_release=candidate, control_wait_seconds=0,
                           timeout_seconds=.02, apply=damage != "plan_only", output=tmp_path / "recovery.json")
    receipt = {"restart_requested": False}
    if damage not in {None, "plan_only"}:
        with pytest.raises((RuntimeError, ValueError, TimeoutError, OSError)):
            controller.recover_preserving_engine(args, receipt)
        if damage != "audit":
            assert receipt["new_engine_stopped_after_failed_acceptance"] is True
            assert events[-2:] == ["stop", "lease_release"]
    else:
        controller.recover_preserving_engine(args, receipt)
        assert receipt["status"] == ("planned" if damage == "plan_only" else "accepted_preserved_inventory")
        assert controller.read_object(paths[0])["modes"] == state["modes"]
    if damage == "plan_only": assert events == ["lease_enter", "lease_release"]
    if damage == "audit": assert events.count("stop") == 1 and "start" not in events
    if damage is None: assert events.count("stop") == events.count("start") == 1
    if damage != "prefix_changed":
        assert {n: (root / n).read_bytes() for n in FILENAMES} == original_journals
    assert receipt["broker_orders"] == receipt["operator_ledger_writes"] == 0


@pytest.mark.parametrize("damage", [None, "fills", "orders", "state", "no_integrity"])
def test_independent_restart_audit_rejects_uncommitted_paper_rows_not_just_changed_modes(tmp_path, damage):
    from scripts.audit_tw_day_trade_restart import committed_financial_fence
    for name in (*FILENAMES, "state.json", "positions.json", "status.json"):
        (tmp_path / name).write_text('{}\n')
    sync = {"production_order_possible": False, "ledger_integrity_ready": True,
            "state_revision": 1, "engine_run_id": "run",
            "journal_generations": paper_journal_generations(tmp_path),
            "projection_generations": paper_projection_generations(tmp_path)}
    if damage == "no_integrity": sync["ledger_integrity_ready"] = False
    (tmp_path / "service_sync.json").write_text(json.dumps(sync))
    if damage in {"fills", "orders", "state"}:
        with (tmp_path / (damage + (".json" if damage == "state" else ".jsonl"))).open("a") as f:
            f.write('{"uncommitted":true}\n')
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    if damage:
        with pytest.raises(RuntimeError, match="financial reconciliation"):
            committed_financial_fence(tmp_path)
    else: assert committed_financial_fence(tmp_path)["state_revision"] == 1
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
