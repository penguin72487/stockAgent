from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import threading
import time
import json

import pytest

from stockagent.live.opening_execution_latency import (
    OpeningExecutionObserver, execution_quantities, opening_execution_slo,
    nonnegative_duration_ms, residual_duration_ms,
)


GATE = datetime.fromisoformat("2026-10-14T09:00:00+08:00")


def test_model_admission_initial_precedes_already_queued_revisions_fifo():
    from stockagent.live.opening_execution_latency import ModelInferenceAdmission

    lock = ModelInferenceAdmission()
    order, entered = [], threading.Event()
    lock.acquire(owner="currently_running", priority=2)

    def run(label, priority):
        if label == "revision1":
            entered.set()
        with lock.claim(owner=label, priority=priority):
            order.append(label)

    def wait_for(count):
        deadline = time.monotonic() + 2
        while sum(lock.snapshot()["queued_by_priority"].values()) < count:
            assert time.monotonic() < deadline
            threading.Event().wait(.001)

    with ThreadPoolExecutor(max_workers=3) as pool:
        one = pool.submit(run, "revision1", 2)
        assert entered.wait(1)
        wait_for(1)
        two = pool.submit(run, "revision2", 2)
        wait_for(2)
        initial = pool.submit(run, "initial", 0)
        wait_for(3)
        assert order == []  # Never preempt the running owner.
        assert lock.snapshot()["owner"]["owner"] == "currently_running"
        lock.release()
        for future in [one, two, initial]:
            future.result(timeout=2)
    assert order == ["initial", "revision1", "revision2"]
    assert not lock.locked()


def test_model_admission_timeout_exception_and_legacy_nonblocking_do_not_leak():
    from stockagent.live.opening_execution_latency import ModelInferenceAdmission

    lock = ModelInferenceAdmission()
    with lock:
        assert lock.locked()
        assert not lock.acquire(blocking=False)
        assert not lock.acquire(timeout=.001, owner="timed-out", priority=0)
        assert lock.snapshot()["queued_by_priority"] == {}
    timing = {}
    with pytest.raises(RuntimeError, match="inference failed"):
        with lock.claim(owner="scheduled:mode", priority=0, timing=timing):
            raise RuntimeError("inference failed")
    assert timing["model_admission_priority"] == 0
    assert timing["model_admission_at_request"]["owner"] is None
    assert lock.acquire(blocking=False)
    lock.release()
    with pytest.raises(RuntimeError, match="unlocked"):
        lock.release()


@pytest.mark.parametrize("value", [None, True, False, "broken", float("nan"), float("inf"), -0.01])
def test_duration_rejects_unknown_or_invalid_as_not_zero(value):
    assert nonnegative_duration_ms(value) is None


def test_duration_residual_requires_every_valid_nonoverlapping_span():
    assert nonnegative_duration_ms(0) == 0.0
    assert residual_duration_ms(300, 0, 250, 0, 40, 0) == 10.0
    assert residual_duration_ms(300, None, 250, 40) is None
    assert residual_duration_ms(40, 20, 30) is None
    assert residual_duration_ms(1.0, 0.5005, 0.5) == 0.0


def test_phase_timer_never_subtracts_cpu_clocks_from_different_threads(monkeypatch):
    from stockagent.live import opening_execution_latency as latency

    elapsed = iter([1., 2., 3., 4.])
    cpu = iter([10., 11., .1, .5])
    threads = iter([101, 101, 202, 202])
    monkeypatch.setattr(latency.time, "perf_counter", lambda: next(elapsed))
    monkeypatch.setattr(latency.time, "thread_time", lambda: next(cpu))
    monkeypatch.setattr(latency, "_phase_thread_identity", lambda: next(threads))
    wall, owner_cpu = {}, {}
    timer = latency.OpeningPhaseTimer(wall, owner_cpu)
    timer.transition("prepare")
    timer.transition("transport")
    timer.finish()
    assert wall == {"prepare": 1000., "transport": 1000.}
    assert owner_cpu["prepare"] is None  # Unknown, not negative CPU or fictitious wait.
    assert owner_cpu["transport"] == pytest.approx(400.)
    timer.finish()  # Idempotent: no clocks, callbacks or synthetic progress.


def test_phase_timer_detects_foreign_progress_even_if_phase_name_does_not_change(monkeypatch):
    from stockagent.live import opening_execution_latency as latency

    elapsed = iter([1., 2., 3.])
    cpu = iter([.1, .2, .4])
    threads = iter([101, 101, 202, 101])
    monkeypatch.setattr(latency.time, "perf_counter", lambda: next(elapsed))
    monkeypatch.setattr(latency.time, "thread_time", lambda: next(cpu))
    monkeypatch.setattr(latency, "_phase_thread_identity", lambda: next(threads))
    wall, owner_cpu = {}, {}
    timer = latency.OpeningPhaseTimer(wall, owner_cpu)
    timer.transition("panel_join")
    timer.transition("panel_join")  # A shared panel builder notifies its waiter.
    timer.finish()  # Original thread again; A -> B -> A still has unknown CPU.
    assert wall == {"panel_join": 1000.}
    assert owner_cpu == {"panel_join": None}


def mode(**overrides):
    return {"market": "mode", "signal_id": "mode-original", "session_date": "2026-10-14",
            "entry_requested_shares": 10000, "entry_filled_shares": 0,
            "entry_unfilled_shares": 10000, "pending_entry_shares": 10000,
            "pending_entry_source_count": 0, "entry_fill_outcome": "no_fill",
            "pending_entry_orders": {},
            "signal_registration_committed": True,
            "entry_fill_policy": "causal_market_full_target_at_best_quote",
            "signal_reason_counts": {}, **overrides}


def publication(markets=("mode",)):
    return {"modes": {market: {"signal_id": market + "-original",
                              "artifact_published_at": (GATE + timedelta(milliseconds=100)).isoformat()}
                      for market in markets}}


def sample(modes, at, *, observer=None, clock="engine_publication_clock_not_economic_event"):
    return (observer or OpeningExecutionObserver({})).samples(modes, committed_at=at, state_revision=1,
        engine_run_id="native-owner", clock_basis=clock)


def audit(modes, rows, markets=("mode",)):
    return opening_execution_slo("2026-10-14", publication(markets), modes, rows,
                                 observed_at=GATE + timedelta(hours=1))


def filled(**overrides):
    return mode(**{"entry_filled_shares": 10000, "entry_unfilled_shares": 0,
                   "pending_entry_shares": 0, "entry_fill_outcome": "filled", **overrides})


def test_all_modes_full_targets_not_registration_or_fast_subset():
    modes = {"mode": filled(), "slow": filled(signal_id="slow-original", market="slow")}
    rows = sample({"mode": modes["mode"]}, GATE + timedelta(milliseconds=800))
    result = audit(modes, rows, ("mode", "slow"))
    assert result["state"] == "incomplete"
    assert all(not stage["passed"] for stage in result["stages"])
    rows += sample({"slow": modes["slow"]}, GATE + timedelta(seconds=20))
    result = audit(modes, rows, ("mode", "slow"))
    assert result["all_modes_complete_from_open_ms"] == 20000
    assert [stage["passed"] for stage in result["stages"]] == [True, True, False, False, False, False]


def test_partial_unsized_or_bad_quantities_cannot_count_as_full_target():
    for current in (mode(), filled(pending_entry_source_count=1), filled(entry_unfilled_shares=1),
                    filled(entry_filled_shares=True), filled(entry_filled_shares=11000),
                    filled(pending_entry_orders={"unknown": {"sizing_pending": True, "status": "cancelled_exit_priority"}}),
                    filled(signal_registration_committed=False), filled(unsized_entry_target_count=False, pending_entry_orders=None),
                    filled(ledger_state_divergence={"kind": "mismatch"})):
        result = audit({"mode": current}, sample({"mode": current}, GATE + timedelta(milliseconds=900)))
        assert result["all_modes_complete_from_open_ms"] is None
        assert all(not stage["passed"] for stage in result["stages"])


@pytest.mark.parametrize("elapsed,passed", [(11000, True), (11001, False)])
def test_eleven_second_full_fill_deadline_does_not_mean_signal_registration(elapsed, passed):
    modes = {"mode": filled()}
    result = audit(modes, sample(modes, GATE + timedelta(milliseconds=elapsed)))
    stage = next(row for row in result["stages"] if row["target_ms"] == 11000)
    assert stage["passed"] is passed


def test_cash_only_mode_is_no_execution_required_never_a_successful_fill():
    cash = mode(entry_requested_shares=0, entry_unfilled_shares=0, pending_entry_shares=0,
                entry_fill_outcome="no_order", signal_reason_counts={"below_one_board_lot": 4, "zero_target_weight": 100})
    rows = sample({"mode": cash}, GATE + timedelta(seconds=2))
    result = audit({"mode": cash}, rows)
    assert result["state"] == "no_execution_required"
    assert result["completed_fill_mode_count"] == 0
    assert result["no_execution_required_mode_count"] == 1
    assert all(not stage["passed"] for stage in result["stages"])
    rows += sample({"actual": filled(market="actual", signal_id="actual-original")}, GATE + timedelta(seconds=3))
    result = audit({"mode": cash, "actual": filled(market="actual", signal_id="actual-original")},
                   rows, ("mode", "actual"))
    assert result["all_modes_complete_from_open_ms"] == 3000


@pytest.mark.parametrize("at,overrides", [
    (GATE + timedelta(milliseconds=50), {}),
    (GATE.replace(tzinfo=None), {}),
    (GATE + timedelta(hours=2), {}),
    (GATE + timedelta(milliseconds=900), {"signal_id": "wrong-signal"}),
    (GATE + timedelta(milliseconds=900), {"clock_basis": "offline_event_clock_not_live_latency"}),
    (GATE + timedelta(milliseconds=900), {"simulation_only": False}),
    (GATE + timedelta(milliseconds=900), {"production_order_possible": True}),
    (GATE + timedelta(milliseconds=900), {"contract": "registration_only"}),
])
def test_backdated_wrong_signal_offline_and_future_clocks_never_pass(at, overrides):
    current = filled()
    rows = sample({"mode": current}, at)
    rows[0].update(overrides)
    result = audit({"mode": current}, rows)
    assert all(not stage["passed"] for stage in result["stages"])
    assert result["modes"]["mode"]["invalid_execution_records"] == 1


def test_replay_completion_is_reported_but_not_live_slo():
    current = filled(entry_fill_policy="official_open_signal_0900_execute_0901_vwap")
    result = audit({"mode": current}, sample({"mode": current}, GATE + timedelta(milliseconds=800)))
    assert result["modes"]["mode"]["state"] == "replay_not_live_execution"
    assert all(not stage["passed"] for stage in result["stages"])


def test_restore_unchanged_marks_emit_no_rows_or_false_first_fill_clock():
    current = mode(entry_filled_shares=5000, entry_unfilled_shares=5000, pending_entry_shares=5000)
    modes = {"mode": current}
    observer = OpeningExecutionObserver(modes)
    before = deepcopy(modes)
    assert not sample(modes, GATE + timedelta(seconds=500), observer=observer)
    current["total_equity_twd"] = 99999.12
    assert not sample(modes, GATE + timedelta(seconds=501), observer=observer)
    current.update(entry_filled_shares=10000, entry_unfilled_shares=0, pending_entry_shares=0,
                   entry_fill_outcome="filled")
    rows = sample(modes, GATE + timedelta(seconds=502), observer=observer)
    assert rows[0]["first_fill_clock_unknown_after_restore"]
    assert not rows[0]["first_fill_observed_this_commit"]
    observer.acknowledge(modes)
    assert not sample(modes, GATE + timedelta(seconds=503), observer=observer)
    assert before["mode"]["entry_filled_shares"] == 5000


def test_newly_sized_target_invalidates_earlier_smaller_completion():
    earlier = filled()
    current = filled(entry_requested_shares=20000, entry_filled_shares=20000)
    rows = sample({"mode": earlier}, GATE + timedelta(milliseconds=500))
    result = audit({"mode": current}, rows)
    assert result["all_modes_complete_from_open_ms"] is None
    rows += sample({"mode": current}, GATE + timedelta(seconds=4))
    assert audit({"mode": current}, rows)["all_modes_complete_from_open_ms"] == 4000


def test_later_fill_in_same_owner_does_not_claim_first_fill_clock_was_lost_after_restore():
    current = mode(entry_filled_shares=5000, entry_unfilled_shares=5000, pending_entry_shares=5000)
    modes = {"mode": current}
    observer = OpeningExecutionObserver({})
    first = sample(modes, GATE + timedelta(milliseconds=300), observer=observer)
    assert first[0]["first_fill_observed_this_commit"]
    assert not first[0]["first_fill_clock_unknown_after_restore"]
    observer.acknowledge(modes)
    current.update(entry_filled_shares=10000, entry_unfilled_shares=0, pending_entry_shares=0)
    later = sample(modes, GATE + timedelta(milliseconds=700), observer=observer)
    assert not later[0]["first_fill_observed_this_commit"]
    assert not later[0]["first_fill_clock_unknown_after_restore"]
    result = audit(modes, first + later)
    assert result["modes"]["mode"]["first_fill_committed_at"] == first[0]["recorded_at"]
    assert result["all_modes_complete_from_open_ms"] == 700


def test_observer_never_mutates_economic_inputs():
    modes = {"mode": filled()}
    original = deepcopy(modes)
    observer = OpeningExecutionObserver({})
    sample(modes, GATE + timedelta(seconds=1), observer=observer)
    observer.acknowledge(modes)
    assert modes == original


def test_old_quote_failure_does_not_hide_later_successfully_filled_targets():
    current = filled(signal_reason_counts={"quote_not_after_signal": 1, "official_open_price_unavailable": 1})
    result = audit({"mode": current}, sample({"mode": current}, GATE + timedelta(seconds=4)))
    assert result["all_modes_complete_from_open_ms"] == 4000
    assert result["modes"]["mode"]["source_reason_counts_are_registration_history"]


def test_precommit_intent_is_not_a_fill_and_does_not_consume_first_fill_clock():
    current = filled(signal_registration_committed=False)
    modes = {"mode": current}
    observer = OpeningExecutionObserver({})
    intent = sample(modes, GATE + timedelta(milliseconds=200), observer=observer)
    assert not intent[0]["all_target_complete"] and not intent[0]["first_fill_observed_this_commit"]
    observer.acknowledge(modes)
    current["signal_registration_committed"] = True
    completed = sample(modes, GATE + timedelta(milliseconds=250), observer=observer)
    assert completed[0]["first_fill_observed_this_commit"]
    assert audit(modes, intent + completed)["all_modes_complete_from_open_ms"] == 250
