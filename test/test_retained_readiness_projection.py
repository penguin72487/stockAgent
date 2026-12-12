"""A calendar projection is not an account change or eligibility approval."""
from copy import deepcopy
from datetime import datetime
import json

import pytest

from stockagent.live import day_trade_addition as addition

NOW = datetime.fromisoformat("2026-11-11T01:40:00+08:00")


def account_pair():
    coverage = {venue: {"covered": True, "dataset": f"{venue}_day_trade_eligibility",
        "error": None, "latest_date": "2026-11-10", "member_count": 100,
        "path": f"/rules/{venue}_day_trade_eligibility.parquet", "target_date": "2026-11-10"}
        for venue in ("twse", "tpex")}
    before = {"retained": {"session_date": "2026-11-10", "cash_twd": 10_000_000.,
        "total_equity_twd": 10_000_100., "open_position_count": 0, "positions": {},
        "engine_status": "session_flat_after_exit", "current_eligibility_coverage": coverage,
        "last_mark_at": "2026-11-10T16:00:00+08:00", "readiness_error": None,
        "configured_enabled": True, "signal_id": "original-decision"}}
    after = deepcopy(before)
    mode = after["retained"]
    mode["engine_status"] = "waiting_09_00_signal"
    for row in mode["current_eligibility_coverage"].values():
        row.update(covered=False, member_count=0, target_date="2026-11-11")
    return before, after


def proof(before, after, *, at=NOW):
    return addition.retained_quiescent_readiness_proof(before, after, observed_at=at)


def test_midnight_projection_keeps_finances_and_missing_eligibility_truthful():
    before, after = account_pair()
    original = deepcopy((before, after))
    assert not addition.retained_accounts_match(before, after)
    result = proof(before, after)
    assert result["account_values_and_execution_intent_unchanged"] is True
    assert result["candidate_before_image_equality_relaxed"] is False
    assert result["native_engine_must_recompute_before_acceptance"] is True
    assert result["markets"]["retained"]["current_coverage"]["twse"]["covered"] is False
    assert (before, after) == original


@pytest.mark.parametrize("field,value", [
    ("cash_twd", 1.), ("total_equity_twd", 1.), ("signal_id", "new-decision"),
    ("unknown_state", True), ("session_date", "2026-11-11"),
    ("pending_signal_id", "pending"), ("pending_entry_shares", 1000),
    ("positions", {"p": {"signed_shares": 1000}}), ("readiness_error", "upstream failed"),
    ("engine_status", "critical_ledger_state_divergence"),
    ("last_mark_at", "2026-11-11T01:00:00+08:00"),
])
def test_account_and_execution_changes_remain_rejected(field, value):
    before, after = account_pair()
    after["retained"][field] = value
    assert proof(before, after) is None


@pytest.mark.parametrize("field,value", [
    ("dataset", "different"), ("path", "/different-source"),
    ("target_date", "2026-11-12"), ("latest_date", "2026-11-12"),
    ("latest_date", "2026-11-09"), ("covered", True), ("member_count", 1),
    ("member_count", False), ("error", "source failed"), ("unknown", True),
])
def test_eligibility_projection_is_narrow_and_does_not_clear_errors(field, value):
    before, after = account_pair()
    after["retained"]["current_eligibility_coverage"]["twse"][field] = value
    assert proof(before, after) is None


@pytest.mark.parametrize("at", ["2026-11-11T09:00:00+08:00", "2026-11-11T13:40:00+08:00",
                               "2026-11-12T01:00:00+08:00", "2026-11-11T01:00:00"])
def test_projection_is_bound_to_this_premarket_clock(at):
    before, after = account_pair()
    assert proof(before, after, at=datetime.fromisoformat(at)) is None


def test_not_a_generic_whitelist_for_readiness_field_changes():
    before, after = account_pair()
    after["retained"]["engine_status"] = before["retained"]["engine_status"]
    assert proof(before, after) is None
    before, after = account_pair()
    before["retained"]["engine_status"] = "blocked_missing_checkpoint"
    assert proof(before, after) is None


def test_source_publication_can_remain_truthfully_ready_without_asserting_it():
    before, after = account_pair()
    for row in after["retained"]["current_eligibility_coverage"].values():
        row.update(covered=True, latest_date="2026-11-11", member_count=101)
    assert proof(before, after)["current_eligibility_readiness_not_asserted"] is True


def test_canonical_cutover_accepts_projection_but_not_one_cent_or_candidate_change(tmp_path, monkeypatch):
    from scripts import promote_tw_day_trade_replay as promoter

    def write(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)

    monkeypatch.setattr(promoter, "datetime", Clock)
    before, after = account_pair()
    old, new, target = (tmp_path / name for name in ("old", "new", "candidate"))
    for root, modes in ((old, before), (new, {"added": {
            "total_equity_twd": 2_000_000., "open_position_count": 0, "positions": {}}})):
        root.mkdir()
        write(root / "state.json", {"modes": modes, "enabled_markets": list(modes)})
        write(root / "rebuild_receipt.json", {"sessions": [{"session_date": "2026-11-10"}]})
        for name in (*addition.LEDGERS, "marks.jsonl"):
            (root / name).write_text(json.dumps({"market": next(iter(modes))}) + "\n")
    monkeypatch.setattr(promoter, "_validate_rebuild", lambda *args, **kwargs: {
        "session_dates": ["2026-11-10"], "session_count": 1})
    monkeypatch.setattr(promoter, "_validate_minute_curve_coverage", lambda *args, **kwargs: {"validated_rows": 540})
    addition.merge_addition(old, new, target, added_market="added")
    original_candidate = (target / "state.json").read_bytes()
    write(old / "state.json", {"modes": after, "enabled_markets": list(after)})
    expected = {"retained", "added"}
    assert not promoter._cutover_blockers(old, target, expected, added_markets={"added"})
    assert addition.validate_addition(target, expected_markets=expected)["old_signal_pins_and_executions_unchanged"]
    assert (target / "state.json").read_bytes() == original_candidate
    after["retained"]["cash_twd"] += .01
    write(old / "state.json", {"modes": after, "enabled_markets": list(after)})
    assert any("retained live accounts" in error for error in promoter._cutover_blockers(
        old, target, expected, added_markets={"added"}))
    changed = json.loads(original_candidate)
    changed["modes"]["retained"]["engine_status"] = "waiting_09_00_signal"
    write(target / "state.json", changed)
    with pytest.raises(ValueError, match="existing account was altered"):
        addition.validate_addition(target, expected_markets=expected)
    # Exercise the real exchange as well: preserve the original six-mode
    # account and record, rather than silently erase, its runtime projection.
    (target / "state.json").write_bytes(original_candidate)
    after["retained"]["cash_twd"] -= .01
    write(old / "state.json", {"modes": after, "enabled_markets": list(after)})
    accepted = addition.validate_addition(target, expected_markets=expected)
    monkeypatch.setattr(promoter, "_validate_rebuild", lambda *args, **kwargs: deepcopy(accepted))
    monkeypatch.setattr(promoter, "_require_added_runtime_policy", lambda *args: None)
    drained = []
    promoter.main(argv=["--live-dir", str(old), "--candidate-dir", str(target),
        "--expected-market", "retained", "--expected-market", "added", "--added-market", "added"],
        before_exchange=lambda: drained.append(True))
    receipt = json.loads((old / "promotion_receipt.json").read_text())
    assert drained == [True]
    assert receipt["acceptance"]["retained_source_readiness_projection"]["markets"]["retained"]["current_status"] == "waiting_09_00_signal"
    assert json.loads((old / "state.json").read_text())["modes"]["retained"] == before["retained"]
    assert json.loads((target / "state.json").read_text())["modes"]["retained"] == after["retained"]
