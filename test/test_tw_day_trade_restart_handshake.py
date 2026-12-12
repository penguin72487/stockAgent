"""A restart verifier must observe a stable account before normal trading resumes."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import date
from types import SimpleNamespace

import pytest

from scripts import run_tw_day_trade_simulation as runner
from stockagent.live import day_trade_maintenance


def test_native_startup_admits_configured_simulation_date_before_touching_ledger(monkeypatch):
    from stockagent.live import service_code_release

    class LedgerBoundaryReached(Exception):
        pass

    seen = []
    build_owner = runner._SessionBrokerFirstOwner

    def broker_owner(day):
        seen.append(day)
        return build_owner(day)

    def stop_at_ledger_boundary(_root):
        raise LedgerBoundaryReached

    monkeypatch.setenv("STOCKAGENT_SERVICE_CODE_RELEASE", "isolated-release-test")
    monkeypatch.setenv("STOCKAGENT_TW_STOCK_BROKER_FIRST_DATE", "2026-11-20")
    monkeypatch.setattr(runner, "_SessionBrokerFirstOwner", broker_owner)
    monkeypatch.setattr(service_code_release, "verify_startup_namespace", lambda *args, **kwargs: None)
    monkeypatch.setattr(runner, "_acquire_engine_lock", stop_at_ledger_boundary)

    with pytest.raises(LedgerBoundaryReached):
        runner.main([])
    assert seen == [date(2026, 11, 20)]


@pytest.mark.parametrize("case", ["qualified", "other_owner", "unheld", "nonflat", "unknown_quantity"])
def test_startup_handshake_only_waits_for_qualified_flat_reload(monkeypatch, case):
    held = {"active": True, "holder": {"owner": "qualified-paper-service-reload"}}
    if case == "other_owner": held["holder"]["owner"] = "other"
    if case == "unheld": held = {"active": False}
    leases = iter((held, held, {"active": False}))
    @contextmanager
    def lease():
        yield next(leases)
    monkeypatch.setattr(day_trade_maintenance, "control_lease", lease)
    calls = []
    state = {"modes": {"m": {"positions": {"p": {"signed_shares": 0}}}}}
    if case == "nonflat": state["modes"]["m"]["positions"]["p"]["signed_shares"] = 1000
    if case == "unknown_quantity": state["modes"]["m"]["positions"]["p"]["signed_shares"] = "0"
    original = deepcopy(state)
    engine = SimpleNamespace(state=state, _persist=lambda now: calls.append("commit"),
                             publish_liveness=lambda now: calls.append("heartbeat"))
    monkeypatch.setattr(runner, "notify_systemd", lambda text: calls.append(text))
    monkeypatch.setattr(runner.time_module, "sleep", lambda seconds: None)
    assert runner._await_controlled_flat_restart_admission(engine) is (case == "qualified")
    assert state == original
    assert calls.count("commit") == (1 if case == "qualified" else 0)
    assert calls.count("heartbeat") == (1 if case == "qualified" else 0)
