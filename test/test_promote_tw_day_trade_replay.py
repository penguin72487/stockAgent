from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from scripts import promote_tw_day_trade_replay as promotion


MARKETS = {"mode_a", "mode_b", "mode_c"}


def _provisional_open_pair():
    proof = {
        "contract": "completed_session_official_open_as_0901_paper_entry_assumption_v1",
        "session_date": "2026-11-09", "symbol": "3150", "simulation_only": True,
        "broker_fill": False, "exchange_fill": False, "opening_time_known": False,
        "full_quantity_assumed": True, "price": 14.95,
        "source_path": "/retained/twse_daily_ohlcv/2026-11-09.json",
        "source_sha256": "a" * 64,
    }
    shared = {
        "session_date": "2026-11-09", "market": "mode_a", "symbol": "3150",
        "entry_fill_policy": promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
        "historical_open_fallback_fill": True, "historical_open_fallback_evidence": proof,
        "entry_price_method": "official_open_fallback_assumption",
        "entry_price_source": "official_daily_session_open_assumed_for_0901",
        "entry_price_guard_contract": "strict_inside_original_take_profit_stop_loss_v1",
        "entry_price_offset_ticks": 0, "stop_trigger_price": 15.4,
        "take_profit_price": 12.7, "counterfactual_0901_price_fill": False,
        "counterfactual_open_price_fill": False, "synthetic_fill": False,
        "synthetic_fallback_fill": False, "paper_market_fill": False,
        "simulation_replay": True,
    }
    signal = {
        **shared, "side": "short", "action": "SELL",
        "recorded_at": "2026-11-09T09:01:00+08:00", "requested_shares": 3000,
        "filled_shares": 3000, "execution_price": 14.95, "sizing_open_price": 14.95,
        "sizing_nav_twd": 2_000_000.0, "filled_weight_basis": "session_start_account_nav",
        "reason": "counterfactual_official_open_when_0901_unavailable",
    }
    fill = {
        **shared, "purpose": "entry", "simulation_only": True,
        "fill_contract": "completed_session_official_open_as_0901_paper_entry_assumption_v1",
        "fill_at": "2026-11-09T09:01:00+08:00", "quantity": 3000,
        "price": 14.95,
    }
    return signal, fill


def _write_provisional_open_pair(path, signals, fills):
    for name, rows in (("signals.jsonl", signals), ("fills.jsonl", fills)):
        (path / name).write_text("".join(json.dumps(row) + "\n" for row in rows))


def test_provisional_open_assumption_requires_matched_disclosed_signal_and_fill(tmp_path):
    signal, fill = _provisional_open_pair()
    _write_provisional_open_pair(tmp_path, [signal], [fill])
    failures = []
    result = promotion._validate_provisional_open_assumptions(
        tmp_path, expected_by_session_market={("2026-11-09", "mode_a"): 1}, failures=failures)
    assert failures == []
    assert result["assumption_entries"] == 1


@pytest.mark.parametrize("mutation", [
    "different_quantity", "different_price", "different_proof", "duplicate_fill",
    "duplicate_signal", "bad_bracket", "bad_nav", "bad_clock", "no_disclosure",
    "wrong_session_count",
])
def test_provisional_open_assumption_rejects_ambiguous_or_inconsistent_evidence(tmp_path, mutation):
    from copy import deepcopy
    signal, fill = _provisional_open_pair()
    signal, fill = deepcopy(signal), deepcopy(fill)
    signals, fills = [signal], [fill]
    expected = {("2026-11-09", "mode_a"): 1}
    if mutation == "different_quantity": fill["quantity"] = 2000
    elif mutation == "different_price": fill["price"] = 15.0
    elif mutation == "different_proof": fill["historical_open_fallback_evidence"]["price"] = 15.0
    elif mutation == "duplicate_fill": fills.append(deepcopy(fill))
    elif mutation == "duplicate_signal": signals.append(deepcopy(signal))
    elif mutation == "bad_bracket": signal["stop_trigger_price"] = 14.95
    elif mutation == "bad_nav": signal["sizing_nav_twd"] = 0
    elif mutation == "bad_clock": signal["recorded_at"] = "2026-11-09T09:02:00+08:00"
    elif mutation == "no_disclosure": signal["historical_open_fallback_evidence"]["exchange_fill"] = True
    elif mutation == "wrong_session_count": expected[("2026-11-09", "mode_a")] = 2
    _write_provisional_open_pair(tmp_path, signals, fills)
    failures = []
    promotion._validate_provisional_open_assumptions(
        tmp_path, expected_by_session_market=expected, failures=failures)
    assert failures


def test_provisional_promotion_needs_explicit_market_and_successful_full_audit(tmp_path, monkeypatch):
    from scripts import audit_tw_day_trade_margin_replay as independent_audit
    from stockagent.live.tw_day_trade_simulation import (
        HISTORICAL_BRACKET_FULL_CROSS_CONTRACT, HISTORICAL_OPEN_FALLBACK_CONTRACT,
    )

    candidate = _candidate(tmp_path)
    state_path, receipt_path = candidate / "state.json", candidate / "rebuild_receipt.json"
    state = json.loads(state_path.read_text())
    state["modes"] = {"mode_a": state["modes"]["mode_a"]}
    state["modes"]["mode_a"].update(entry_fill_policy=promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
        entry_fill_contract=promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT)
    state_path.write_text(json.dumps(state))
    receipt = json.loads(receipt_path.read_text())
    receipt.update(provisional_minute_source_coverage=True,
        historical_open_fallback_assumption=HISTORICAL_OPEN_FALLBACK_CONTRACT,
        historical_bracket_cross_assumption=HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
        official_daily_close_reference_when_minute_missing=True,
        replay_contract={"entry": promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT,
                         "terminal_close_contract": promotion.TERMINAL_CLOSE_UNLIMITED_CONTRACT})
    session = receipt["sessions"][0]
    session["session_date"] = "2026-11-09"
    session["close"] = {"status": "session_flat_with_nontrade_book_assumptions"}
    session["modes"] = [row for row in session["modes"] if row["market"] == "mode_a"]
    session["modes"][0]["entry"] = {
        "entry_fill_policy": promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
        "entry_fill_count": 1, "entry_0901_minute_price_fill_count": 0,
        "entry_fill_is_synthetic": False,
    }
    receipt_path.write_text(json.dumps(receipt))
    signal, fill = _provisional_open_pair()
    _write_provisional_open_pair(candidate, [signal], [fill])
    monkeypatch.setattr(promotion, "_validate_minute_curve_coverage", lambda *a, **kw: {})
    monkeypatch.setattr(promotion, "_validate_provisional_signal_lineage", lambda *a, **kw: {
        "signal_count": 1, "source_hashes": {}})
    audit = {"full_requested_range_passed": True, "provisional_minute_source_coverage": True,
             "complete_minute_source_coverage_verified": False,
             "official_open_0901_assumption_entries": 1,
             "provisional_nontrade_accounting_assumptions": 1, "errors": []}
    monkeypatch.setattr(independent_audit, "audit", lambda *a, **kw: audit)
    with pytest.raises(RuntimeError):
        promotion._validate_rebuild(candidate, expected_markets={"mode_a"})
    with pytest.raises(ValueError, match="market"):
        promotion._validate_rebuild(candidate, expected_markets={"mode_a"},
                                    allow_provisional_research_market="mode_b")
    result = promotion._validate_rebuild(candidate, expected_markets={"mode_a"},
                                        allow_provisional_research_market="mode_a")
    assert result["provisional_research"]["official_open_assumptions"] == 1
    assert result["provisional_research"]["complete_minute_source_coverage_verified"] is False
    audit["full_requested_range_passed"] = False
    with pytest.raises(RuntimeError, match="audit failed"):
        promotion._validate_rebuild(candidate, expected_markets={"mode_a"},
                                    allow_provisional_research_market="mode_a")


def _provisional_signal_lineage_fixture(tmp_path):
    import hashlib
    source = tmp_path / "source"
    source.mkdir()
    opening, weights, summary = source / "official_open.csv", source / "target_weights.parquet", source / "summary.json"
    opening.write_bytes(b"official opening")
    weights.write_bytes(b"weights")
    digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    summary.write_text(json.dumps({"market": "mode_a", "signal_id": "exact-signal",
        "checkpoint_fingerprint": "exact-checkpoint", "counterfactual_signal_regeneration": True,
        "simulation_only": True, "production_order_possible": False,
        "counterfactual_open_provenance": {"source": "official_daily_session_open",
            "input_path": str(opening), "input_sha256": digest(opening)}}))
    item = {"session_date": "2026-11-09", "market": "mode_a", "signal_id": "exact-signal",
        "summary_path": str(summary), "summary_sha256": digest(summary),
        "weights_path": str(weights), "weights_sha256": digest(weights),
        "open_input_path": str(opening), "open_input_sha256": digest(opening)}
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    preflight = {"contract": "exact_selected_signal_preflight_v1", "status": "accepted_sources_only",
        "simulation_only": True, "production_order_possible": False,
        "execution_or_minute_coverage_accepted": False, "expected_signals": 1,
        "accepted_signals": 1, "failures": [], "artifacts": [item]}
    (candidate / "signal_preflight.json").write_text(json.dumps(preflight))
    receipt = {"signal_preflight": {"sha256": digest(candidate / "signal_preflight.json")},
        "sessions": [{"session_date": "2026-11-09", "modes": [dict(item)]}]}
    return candidate, receipt, item


def test_provisional_lineage_pins_checkpoint_all_input_files_and_session(tmp_path):
    candidate, receipt, item = _provisional_signal_lineage_fixture(tmp_path)
    result = promotion._validate_provisional_signal_lineage(
        candidate, receipt=receipt, market="mode_a", checkpoint_fingerprint="exact-checkpoint")
    assert result["signal_count"] == 1
    assert result["source_hashes"][item["open_input_path"]] == item["open_input_sha256"]


@pytest.mark.parametrize("field", ["summary_path", "weights_path", "open_input_path"])
def test_provisional_lineage_rejects_any_changed_source(tmp_path, field):
    candidate, receipt, item = _provisional_signal_lineage_fixture(tmp_path)
    Path(item[field]).write_bytes(b"changed after preflight")
    with pytest.raises((ValueError, RuntimeError), match="signal|source|hash"):
        promotion._validate_provisional_signal_lineage(
            candidate, receipt=receipt, market="mode_a", checkpoint_fingerprint="exact-checkpoint")


@pytest.mark.parametrize("field", ["official_open_fallback_source_hashes", "research_close_source_hashes",
    "nontrade_source_hashes", "finmind_projection_source_hashes"])
def test_cutover_rechecks_each_independent_source_hash(tmp_path, field):
    import hashlib

    source = tmp_path / "source.dat"
    source.write_bytes(b"verified original")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    audit = {"source_hashes": {}, "corporate_action_source_hashes": {}, field: {str(source): digest}}
    acceptance = {"strict_intraday_audit": audit, "signal_ledger_validation": {}}
    promotion._revalidate_margin_sources(tmp_path, acceptance)
    source.write_bytes(b"changed after validation")
    with pytest.raises(RuntimeError, match="source changed"):
        promotion._revalidate_margin_sources(tmp_path, acceptance)


def test_cutover_rechecks_receipted_official_calendar(tmp_path):
    from scripts.audit_tw_day_trade_margin_replay import _verify_calendar_coverage
    from test_tw_public_data_downloader import _write_validated_taiex_calendar

    session, later = date(2024, 1, 2), date(2024, 1, 3)
    digest = _write_validated_taiex_calendar(
        tmp_path, [session], coverage_start=session, coverage_end=later,
    )
    calendar = tmp_path / "twse_taiex_ohlc.parquet"
    dates = [session.isoformat()]
    rebuild = {"official_session_calendar": {"path": str(calendar), "sha256": digest,
               "start_date": dates[0], "end_date": dates[0], "session_count": 1}}
    (tmp_path / "rebuild_receipt.json").write_text(json.dumps(rebuild))
    audit = {"source_hashes": {}, "corporate_action_source_hashes": {},
             "official_calendar_verification": _verify_calendar_coverage(rebuild, dates, prefix=False)}
    acceptance = {"strict_intraday_audit": audit, "signal_ledger_validation": {}, "session_dates": dates}
    promotion._revalidate_margin_sources(tmp_path, acceptance)
    _write_validated_taiex_calendar(
        tmp_path, [session, later], coverage_start=session, coverage_end=later,
    )
    # A legitimately receipted append can be audited again, but cannot silently
    # substitute a different generation between validation and the exchange.
    assert _verify_calendar_coverage(rebuild, dates, prefix=False)["verified_sessions"] == 1
    with pytest.raises(RuntimeError, match="calendar.*changed"):
        promotion._revalidate_margin_sources(tmp_path, acceptance)


def test_cutover_rechecks_provisional_signal_sources(tmp_path):
    import hashlib
    source = tmp_path / "signal.parquet"
    source.write_bytes(b"verified")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    acceptance = {"strict_intraday_audit": {"source_hashes": {}, "corporate_action_source_hashes": {}},
                  "signal_ledger_validation": {"provisional_signal_lineage": {
                      "source_hashes": {str(source): digest}}}}
    promotion._revalidate_margin_sources(tmp_path, acceptance)
    source.write_bytes(b"modified")
    with pytest.raises(RuntimeError, match="signal source changed"):
        promotion._revalidate_margin_sources(tmp_path, acceptance)


def test_daily_entry_sweeps_and_lifetime_reductions_have_distinct_clocks(tmp_path, monkeypatch):
    from copy import deepcopy

    candidate = _candidate(tmp_path)
    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text())
    receipt["replay_contract"] = {"entry": promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT}
    first = receipt["sessions"][0]
    second = deepcopy(first)
    second["session_date"] = "2026-08-14"
    receipt["sessions"].append(second)
    for session, entry_count, reduction_count in ((first, 3, 2), (second, 1, 3)):
        for mode in session["modes"]:
            mode["after_close"].update(entry_post_0901_minute_price_fill_count=entry_count,
                                       rebalance_reduction_post_0901_fill_count=reduction_count)
    receipt_path.write_text(json.dumps(receipt))
    observed = {}
    monkeypatch.setattr(promotion, "_validate_minute_curve_coverage", lambda *a, **kw: {})
    monkeypatch.setattr(promotion, "_validate_0901_minute_price_signal_ledger", lambda *a, **kw: {})
    def fills(*args, **kwargs):
        observed.update(kwargs)
        return {}
    monkeypatch.setattr(promotion, "_validate_0901_minute_price_fill_ledger", fills)
    promotion._validate_rebuild(candidate, expected_markets=MARKETS)
    assert observed["expected_post_0901_sweep_fills"] == 7 * len(MARKETS)
    assert observed["expected_sweep_by_session"] == {
        (day, market): counts for day, counts in (("2026-08-13", (3, 2)), ("2026-08-14", (1, 1)))
        for market in MARKETS
    }
    second["modes"][0]["after_close"]["rebalance_reduction_post_0901_fill_count"] = 1
    receipt_path.write_text(json.dumps(receipt))
    with pytest.raises(RuntimeError, match="counters regressed"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_sweep_counts_are_checked_per_session_not_just_grand_total(tmp_path):
    rows = [dict(session_date=day, market="a", symbol="2330", position_id=f"p-{day}",
                 fill_at=f"{day}T09:02:00+08:00", price=100., quantity=1000,
                 observed_minute_volume_lots=2., entry_fill_policy=promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
                 entry_price_method="minute_vwap", simulation_replay=True,
                 counterfactual_minute_sweep_fill=True, purpose="entry",
                 fill_contract=promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT)
            for day in ("2026-08-13", "2026-08-14")]
    (tmp_path / "fills.jsonl").write_text("".join(json.dumps(row)+"\n" for row in rows))
    failures = []
    promotion._validate_0901_minute_price_fill_ledger(
        tmp_path, expected_fills=0, failures=failures, expected_post_0901_sweep_fills=2,
        expected_sweep_by_session={(day, "a"): (1, 0) for day in ("2026-08-13", "2026-08-14")})
    assert not failures
    promotion._validate_0901_minute_price_fill_ledger(
        tmp_path, expected_fills=0, failures=failures, expected_post_0901_sweep_fills=2,
        expected_sweep_by_session={("2026-08-13", "a"): (0, 0), ("2026-08-14", "a"): (2, 0)})
    assert len(failures) == 2
    assert all("minute-sweep session counts" in error for error in failures)


def test_failed_validation_writes_full_non_promotable_receipt(tmp_path, monkeypatch):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    output = tmp_path / "failure.json"
    def fail(*args, **kwargs):
        raise promotion.ReplayValidationError(["first gate", "second gate"])
    monkeypatch.setattr(promotion, "_validate_rebuild", fail)
    monkeypatch.setattr(sys, "argv", ["promote", "--live-dir", str(live), "--candidate-dir", str(candidate),
                                     "--expected-market", "mode_a", "--validate-only",
                                     "--validation-receipt", str(output)])
    with pytest.raises(promotion.ReplayValidationError):
        promotion.main()
    assert json.loads(output.read_text())["failures"] == ["first gate", "second gate"]
    assert json.loads(output.read_text())["cutover"]["ready"] is False


def test_minute_sweep_validator_shares_capacity_across_reduction_and_entry(
    tmp_path: Path,
) -> None:
    candidate = tmp_path / "candidate-sweep"
    candidate.mkdir()
    base = {
        "session_date": "2026-08-13",
        "market": "mode_a",
        "symbol": "2330",
        "position_id": "mode_a:2026-08-13:2330",
        "fill_at": "2026-08-13T09:02:00+08:00",
        "price": 1_000.0,
        "quantity": 1_000,
        "observed_minute_volume_lots": 6.0,
        "entry_fill_policy": promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
        "entry_price_method": "minute_vwap",
        "simulation_replay": True,
        "counterfactual_minute_sweep_fill": True,
        "fill_contract": promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT,
    }
    rows = [
        {**base, "purpose": "next_signal_inventory_delta_minute_sweep"},
        {**base, "purpose": "entry"},
        {**base, "purpose": "entry_completion"},
    ]
    (candidate / "fills.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows),
        encoding="utf-8",
    )
    failures: list[str] = []
    promotion._validate_0901_minute_price_fill_ledger(
        candidate,
        expected_fills=0,
        expected_post_0901_sweep_fills=3,
        failures=failures,
    )
    assert failures == []

    with (candidate / "fills.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({**base, "purpose": "entry"}) + "\n")
    failures = []
    promotion._validate_0901_minute_price_fill_ledger(
        candidate,
        expected_fills=0,
        expected_post_0901_sweep_fills=4,
        failures=failures,
    )
    assert any("shared minute capacity exceeded" in failure for failure in failures)

    (candidate / "fills.jsonl").write_text(
        json.dumps({**base, "purpose": "entry_completion"}) + "\n",
        encoding="utf-8",
    )
    failures = []
    promotion._validate_0901_minute_price_fill_ledger(
        candidate,
        expected_fills=0,
        expected_post_0901_sweep_fills=1,
        failures=failures,
    )
    assert any("invalid post-09:01 minute sweep" in failure for failure in failures)


def test_reduction_receipt_counter_is_per_symbol_minute_order(tmp_path: Path) -> None:
    candidate = tmp_path / "candidate-multi-position-reduction"
    candidate.mkdir()
    base = {
        "session_date": "2026-08-13",
        "market": "mode_a",
        "symbol": "2330",
        "fill_at": "2026-08-13T09:02:00+08:00",
        "price": 1_000.0,
        "quantity": 1_000,
        "observed_minute_volume_lots": 4.0,
        "entry_fill_policy": promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
        "entry_price_method": "minute_vwap",
        "simulation_replay": True,
        "counterfactual_minute_sweep_fill": True,
        "fill_contract": promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT,
        "purpose": "next_signal_inventory_delta_minute_sweep",
    }
    rows = [
        {**base, "position_id": "old-position-a"},
        {**base, "position_id": "old-position-b"},
    ]
    (candidate / "fills.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )
    failures: list[str] = []
    result = promotion._validate_0901_minute_price_fill_ledger(
        candidate,
        expected_fills=0,
        expected_post_0901_sweep_fills=1,
        failures=failures,
    )
    assert failures == []
    assert result["fill_ledger_post_0901_minute_sweep_fills"] == 2
    assert result["fill_ledger_post_0901_receipt_counter_units"] == 1


def test_drain_runs_after_validation_and_changed_benchmark_blocks_exchange(tmp_path, monkeypatch):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    (live / "state.json").write_text(
        json.dumps({"modes": {"mode_a": {"session_date": "2026-08-13", "positions": {}}}})
    )
    state = json.loads((candidate / "state.json").read_text())
    state["modes"]["mode_a"]["session_date"] = "2026-08-13"
    (candidate / "state.json").write_text(json.dumps(state))
    stages = []
    def validate(*args, **kwargs):
        stages.append("validated")
        return {"promotion_input_hashes": promotion._promotion_input_hashes(candidate)}
    def drain():
        assert stages == ["validated"]
        stages.append("drained")
        (candidate / "benchmark_history.json").write_text('{"changed": true}')
    monkeypatch.setattr(promotion, "_validate_rebuild", validate)
    monkeypatch.setattr(promotion, "_exchange_directories", lambda *args: stages.append("exchanged"))
    monkeypatch.setattr(sys, "argv", ["promote", "--live-dir", str(live), "--candidate-dir", str(candidate),
                                    "--expected-market", "mode_a"])
    with pytest.raises(RuntimeError, match="history changed after validation"):
        promotion.main(before_exchange=drain)
    assert stages == ["validated", "drained"]


def test_expired_source_evidence_does_not_drain_live_writer(tmp_path, monkeypatch):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    monkeypatch.setattr(promotion, "_validate_rebuild", lambda *a, **kw: {
        "strict_intraday_audit": {"source_hashes": {},
            "corporate_action_source_hashes": {str(live / "corporate.parquet"): "stale"}},
        "signal_ledger_validation": {},
    })
    (live / "corporate.parquet").write_bytes(b"changed source")
    monkeypatch.setattr(promotion, "_cutover_blockers", lambda *a, **kw: [])
    with pytest.raises(RuntimeError, match="corporate-action source changed"):
        promotion.main(argv=["--live-dir", str(live), "--candidate-dir", str(candidate),
                             "--expected-market", "mode_a"],
                       before_exchange=lambda: pytest.fail("drained with expired sources"))


def test_validate_only_saves_proof_outside_ledgers_without_exchange(tmp_path, monkeypatch):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    (live / "state.json").write_text(
        json.dumps({"modes": {"mode_a": {"session_date": "2026-08-13", "positions": {}}}})
    )
    state = json.loads((candidate / "state.json").read_text())
    state["modes"]["mode_a"]["session_date"] = "2026-08-13"
    (candidate / "state.json").write_text(json.dumps(state))
    receipt = tmp_path / "validation.json"
    monkeypatch.setattr(promotion, "_validate_rebuild", lambda *args, **kwargs: {"proof": "ok"})
    monkeypatch.setattr(promotion, "_exchange_directories", lambda *args: pytest.fail("exchanged"))
    args = ["promote", "--live-dir", str(live), "--candidate-dir", str(candidate),
            "--expected-market", "mode_a", "--validate-only", "--validation-receipt", str(receipt)]
    monkeypatch.setattr(sys, "argv", args)
    promotion.main()
    assert json.loads(receipt.read_text()) == {
        "status": "validated",
        "acceptance": {"proof": "ok"},
        "cutover": {"ready": True, "blockers": []},
    }
    monkeypatch.setattr(sys, "argv", args[:-1] + [str(candidate / "bad.json")])
    with pytest.raises(ValueError, match="outside both ledgers"):
        promotion.main()


def test_cutover_rejects_an_older_candidate_even_when_live_is_flat(tmp_path):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    (live / "state.json").write_text(json.dumps({
        "modes": {
            market: {"session_date": "2026-09-22", "positions": {}}
            for market in MARKETS
        }
    }))
    state = json.loads((candidate / "state.json").read_text())
    for mode in state["modes"].values():
        mode["session_date"] = "2026-09-21"
    (candidate / "state.json").write_text(json.dumps(state))

    blockers = promotion._cutover_blockers(live, candidate, MARKETS)
    assert len(blockers) == len(MARKETS)
    assert all("precedes live session 2026-09-22" in item for item in blockers)


def test_cutover_rejects_live_inventory_after_dates_match(tmp_path):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    (live / "state.json").write_text(json.dumps({
        "modes": {
            market: {
                "session_date": "2026-08-13",
                "positions": {"carry": {"signed_shares": 1000}} if market == "mode_a" else {},
            }
            for market in MARKETS
        }
    }))
    state = json.loads((candidate / "state.json").read_text())
    for mode in state["modes"].values():
        mode["session_date"] = "2026-08-13"
    (candidate / "state.json").write_text(json.dumps(state))

    assert promotion._cutover_blockers(live, candidate, MARKETS) == [
        "mode_a: live paper inventory remains open"
    ]


def test_cutover_only_excludes_explicitly_retired_modes(tmp_path):
    candidate = _candidate(tmp_path)
    live = tmp_path / 'live'
    live.mkdir()
    state = {'enabled_markets': sorted(MARKETS), 'modes': {
        **{market: {'positions': {}} for market in MARKETS},
        'retired': {'configured_enabled': False, 'positions': {'x': {'signed_shares': 1000}}}}}
    (live / 'state.json').write_text(json.dumps(state))
    assert promotion._cutover_blockers(live, candidate, MARKETS) == []
    state['modes']['retired'].pop('configured_enabled')
    (live / 'state.json').write_text(json.dumps(state))
    assert promotion._cutover_blockers(live, candidate, MARKETS)


def test_cutover_restores_an_explicitly_expected_previously_hidden_mode(tmp_path):
    candidate = _candidate(tmp_path)
    live = tmp_path / "live"
    live.mkdir()
    hidden = sorted(MARKETS)[0]
    state = {"enabled_markets": sorted(MARKETS - {hidden}), "modes": {
        market: {"configured_enabled": market != hidden, "positions": {}}
        for market in MARKETS}}
    (live / "state.json").write_text(json.dumps(state))
    assert promotion._cutover_blockers(live, candidate, MARKETS) == []
    state["modes"][hidden]["positions"] = {"owned": {"signed_shares": 1000}}
    (live / "state.json").write_text(json.dumps(state))
    assert promotion._cutover_blockers(live, candidate, MARKETS) == [
        f"{hidden}: live paper inventory remains open"]


def _candidate(tmp_path: Path, *, register_result: str = "registered") -> Path:
    root = tmp_path / "candidate"
    root.mkdir()
    modes = {
        market: {
            "entry_fill_policy": "causal_best_quote",
            "entry_fill_is_synthetic": False,
            "positions": {"2330": {"signed_shares": 0}},
            "total_equity_twd": 10_000_000.0,
        }
        for market in MARKETS
    }
    (root / "state.json").write_text(json.dumps({"modes": modes}), encoding="utf-8")
    (root / "rebuild_receipt.json").write_text(
        json.dumps(
            {
                "simulation_only": True,
                "production_order_possible": False,
                "sessions": [
                    {
                        "session_date": "2026-08-13",
                        "close": {"status": "settled_official_close"},
                        "modes": [
                            {
                                "market": market,
                                "register_result": register_result,
                                "after_close": {"open_position_rows": 0},
                            }
                            for market in sorted(MARKETS)
                        ],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    base = datetime.fromisoformat("2026-08-13T09:01:00+08:00")
    minute_rows = [
        {
            "session_date": "2026-08-13",
            "market": market,
            "minute": (base + timedelta(minutes=offset)).isoformat(
                timespec="minutes"
            ),
            "historical_minute_replay": True,
            "minute_valuation_contract": promotion.MINUTE_CURVE_CONTRACT,
            "valuation_source": "shioaji_historical_1m_close_with_last_trade_carry",
            "fresh_trade_notional_coverage_ratio": 1.0,
            "fresh_trade_position_count": 0,
            "last_trade_carried_position_count": 0,
            "missing_price_position_count": 0,
            "valuation_executable": False,
        }
        for market in sorted(MARKETS)
        for offset in range(promotion.MINUTE_CURVE_SESSION_POINTS)
    ]
    marks_path = root / "marks.jsonl"
    marks_path.write_text(
        "".join(json.dumps(row) + "\n" for row in minute_rows),
        encoding="utf-8",
    )
    benchmark_path = root / "benchmark_history.json"
    benchmark_path.write_text(json.dumps({"marks": []}), encoding="utf-8")
    (root / "minute_curve_receipt.json").write_text(
        json.dumps(
            {
                "simulation_only": True,
                "production_order_possible": False,
                "start_date": "2026-08-13",
                "end_date": "2026-08-13",
                "minute_contract": promotion.MINUTE_CURVE_CONTRACT,
                "linear_interpolation_used": False,
                "accepted_09_01_strategy_and_13_30_endpoints_preserved": True,
                "coverage_after_fetch": {"missing_pairs": 0},
                "strategy": {
                    "session_dates": ["2026-08-13"],
                    "markets": sorted(MARKETS),
                    "generated_rows": len(minute_rows),
                },
                "outputs": {
                    "marks": {"sha256": promotion._sha256(marks_path)},
                    "benchmark_history": {
                        "sha256": promotion._sha256(benchmark_path)
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    return root


def test_validate_rebuild_accepts_exact_flat_mode_set(tmp_path: Path) -> None:
    result = promotion._validate_rebuild(_candidate(tmp_path), expected_markets=MARKETS)

    assert result["registrations"] == 3
    assert result["mode_set"] == sorted(MARKETS)
    assert result["final_open_positions"] == {market: 0 for market in sorted(MARKETS)}
    assert result["minute_curve_validation"]["validated_rows"] == 810
    assert (
        result["minute_curve_validation"]["unverified_historical_interior_rows"]
        == 0
    )


@pytest.mark.parametrize("broken", [None, "readback", "symbol", "other_opening", "claim_complete"])
@pytest.mark.parametrize("first_bar", [False, True])
def test_explicit_cost_valuation_preserves_other_opening_source_gates(tmp_path, broken, first_bar):
    from scripts.rebuild_tw_day_trade_minute_curves import opening_assumption_policy
    policy = opening_assumption_policy(first_bar)
    contract = policy["contract"]
    candidate = _candidate(tmp_path)
    fills = candidate / "fills.jsonl"
    fills.touch()
    path = candidate / "minute_curve_receipt.json"
    receipt = json.loads(path.read_text())
    receipt.update(opening_marks_revalued_at_completed_minute=False,
        accepted_13_30_endpoints_preserved=True,
        accepted_09_01_strategy_and_13_30_endpoints_preserved=False,
        unchanged_fills_sha256=promotion._sha256(fills))
    receipt[policy["flag"]] = True
    receipt["strategy"][policy["key"]] = {
        "contract": contract, "authorized_targets": [["mode_a", "2026-08-13", "2330"]]}
    receipt["strategy"][policy["readback"]] = {
        "contract": contract, "verified_symbol_points": 1,
        "market_observation_verified": False, "financial_journals_changed": False,
        **({"later_bar_source_verified": True} if first_bar else {})}
    marks = candidate / "marks.jsonl"
    rows = [json.loads(line) for line in marks.read_text().splitlines()]
    for row in rows:
        if row["minute"][11:16] == "09:01" and row["market"] == "mode_a":
            symbol = "2330" if broken != "symbol" else "2317"
            row["valuation_stale"] = True
            row[policy["key"]] = {
                "contract": contract, "cohorts": [{"symbol": symbol,
                    **({"reference_bar": {"symbol": symbol, "session_date": "2026-08-13",
                         "source_minute": "2026-08-13T09:02+08:00"}} if first_bar else {})}],
                **({"uses_later_observation": True, "causal_0901_market_observation": False} if first_bar else {})}
        if broken == "other_opening" and row["minute"][11:16] == "09:01" and row["market"] == "mode_b":
            row.pop("historical_minute_replay")
    if broken == "readback":
        receipt["strategy"].pop(policy["readback"])
    if broken == "claim_complete":
        receipt["opening_marks_revalued_at_completed_minute"] = True
    marks.write_text("".join(json.dumps(row) + "\n" for row in rows))
    receipt["outputs"]["marks"]["sha256"] = promotion._sha256(marks)
    path.write_text(json.dumps(receipt))
    failures = []
    accepted = promotion._validate_minute_curve_coverage(candidate,
        completed_session_dates=["2026-08-13"], expected_markets=MARKETS, failures=failures)
    if broken:
        assert failures
    else:
        assert failures == [] and accepted["validated_rows"] == 810
        assert accepted["opening_marks_revalued_at_completed_minute"] is False
        assert accepted[policy["key"]]["verified_minute_points"] == 1
        assert accepted[policy["key"]]["market_observation_verified"] is False


def test_v2_replay_is_not_promoted_without_independent_source_audit(tmp_path, monkeypatch):
    candidate = _candidate(tmp_path)
    path = candidate / "rebuild_receipt.json"
    receipt = json.loads(path.read_text())
    receipt["replay_contract"] = {"entry": promotion.PRIOR_PAPER_ELSE_0901_FULL_REPLAY_CONTRACT_V2}
    path.write_text(json.dumps(receipt))
    monkeypatch.setattr(promotion, "_verified_prior_paper_manifest", lambda *args: {})
    monkeypatch.setattr(promotion, "_validate_0901_minute_price_signal_ledger", lambda *a, **kw: {})
    monkeypatch.setattr(promotion, "_validate_0901_minute_price_fill_ledger", lambda *a, **kw: {})
    with pytest.raises(promotion.ReplayValidationError, match="independent causal-reference"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_carry_promotion_is_explicit_and_requires_full_independent_audit(tmp_path, monkeypatch):
    from stockagent.live.tw_day_trade_simulation import MARGIN_CARRY_CONTRACT
    from stockagent.live.tw_share_replacement import ODD_LOT_BOARD_PRICE
    candidate = _candidate(tmp_path)
    state_path, receipt_path = candidate / "state.json", candidate / "rebuild_receipt.json"
    state, receipt = json.loads(state_path.read_text()), json.loads(receipt_path.read_text())
    for mode in state["modes"].values():
        mode.update(margin_carry_contract=MARGIN_CARRY_CONTRACT, odd_lot_execution_policy=ODD_LOT_BOARD_PRICE)
        mode["positions"]["2330"]["signed_shares"] = 750
    for row in receipt["sessions"][0]["modes"]:
        row["after_close"]["open_position_rows"] = 1
    receipt["sessions"][0]["close"]["status"] = "assumed_margin_inventory_carried"
    receipt["replay_contract"] = {"residual": MARGIN_CARRY_CONTRACT, "odd_lot_execution_policy": ODD_LOT_BOARD_PRICE}
    state_path.write_text(json.dumps(state)); receipt_path.write_text(json.dumps(receipt))
    with pytest.raises(RuntimeError, match="not flat"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)
    monkeypatch.setattr("scripts.audit_tw_day_trade_margin_replay.audit",
                        lambda *_: {"full_requested_range_passed": False, "errors": ["missing source"]})
    with pytest.raises(RuntimeError, match="full source/accounting audit failed"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS, allow_margin_carry=True)
    monkeypatch.setattr("scripts.audit_tw_day_trade_margin_replay.audit",
                        lambda *_: {"full_requested_range_passed": True})
    with pytest.raises(RuntimeError, match="requires independent minute valuation parity"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS, allow_margin_carry=True)
    minute_path = candidate / "minute_curve_receipt.json"
    minute = json.loads(minute_path.read_text())
    fills = candidate / "fills.jsonl"
    fills.touch()
    minute.update(carried_inventory_revalued_from_unchanged_executions=True,
                  independent_carried_valuation_parity_required=True,
                  independent_carried_valuation_parity_passed=True,
                  unchanged_fills_sha256=promotion._sha256(fills))
    minute["strategy"].update(differing_original_equity_points=1,
                              maximum_original_equity_difference_twd=500)
    minute_path.write_text(json.dumps(minute))
    with pytest.raises(RuntimeError, match="requires independent minute valuation parity"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS, allow_margin_carry=True)
    minute["strategy"].update(differing_original_equity_points=0,
                              maximum_original_equity_difference_twd=0.0)
    minute_path.write_text(json.dumps(minute))
    with pytest.raises(RuntimeError, match="benchmark minute coverage failed"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS, allow_margin_carry=True)
    benchmark = candidate / "benchmark_history.json"
    rows = []
    for key, clock, count in (("benchmark_0050", "09:00", 271), ("benchmark_2330", "09:00", 271),
                              ("benchmark_tx_continuous", "08:45", 300)):
        start = datetime.fromisoformat(f"2026-08-13T{clock}:00+08:00")
        rows.extend(dict(benchmark_id=key, session_date="2026-08-13",
                         minute=(start + timedelta(minutes=i)).isoformat(timespec="minutes")) for i in range(count))
    benchmark.write_text(json.dumps({"marks": rows}))
    minute["outputs"]["benchmark_history"]["sha256"] = promotion._sha256(benchmark)
    minute_path.write_text(json.dumps(minute))
    accepted = promotion._validate_rebuild(candidate, expected_markets=MARKETS, allow_margin_carry=True)
    assert accepted["final_open_positions"] == dict.fromkeys(MARKETS, 1)
    assert accepted["margin_carry_audit"]["full_requested_range_passed"]
    assert accepted["benchmark_minute_validation"]["rows"]["benchmark_0050"] == 271
    # Same row count and endpoints are not proof of the interior minute grid.
    rows[1]["minute"] = "2026-08-13T09:01:30+08:00"
    benchmark.write_text(json.dumps({"marks": rows}))
    with pytest.raises(RuntimeError, match="exact one-minute grid"):
        promotion._validate_benchmarks(candidate, completed_session_dates=["2026-08-13"])


@pytest.mark.parametrize("volume,passed", [(0., True), (1., False), (float("nan"), False)])
def test_unfilled_open_requires_receipted_absent_or_zero_volume_minute(tmp_path, volume, passed):
    import polars as pl
    from downloader.download_shioaji_tw_minute_kbars import RECEIPT_SCHEMA_VERSION, SOURCE_NAME, STORAGE_FREQUENCY
    path = tmp_path / "minute_chunks/2330/2026-08-13_2026-08-13.parquet"
    path.parent.mkdir(parents=True)
    pl.DataFrame({"date": [datetime(2026, 8, 13).date()]*2,
                  "ts": [datetime(2026, 8, 13, 9, 1), datetime(2026, 8, 13, 9, 3)],
                  "Close": [100., 101.], "Volume": [volume, 1.]}).write_parquet(path)
    proof = dict(schema_version=RECEIPT_SCHEMA_VERSION, source=SOURCE_NAME, storage_frequency=STORAGE_FREQUENCY,
                 symbol="2330", start_date="2026-08-13", end_date="2026-08-13", status="ok", rows=2,
                 returned_dates=["2026-08-13"], output_receipt=dict(path=str(path), size=path.stat().st_size,
                     sha256=promotion._sha256(path)))
    (tmp_path / "minute_curve_receipt.json").write_text(json.dumps({"local_minute_sources": [{"root": str(tmp_path)}]}))
    pairs = {("2330", "2026-08-13")}
    with pytest.raises(RuntimeError, match="missing=1"):
        promotion._verify_absent_0901_prices(tmp_path, pairs)
    path.with_suffix(".receipt.json").write_text(json.dumps(proof))
    if passed:
        assert promotion._verify_absent_0901_prices(tmp_path, pairs)["receipt_verified_absent_price_pairs"] == 1
    else:
        with pytest.raises(RuntimeError, match="positive_volume=1"):
            promotion._verify_absent_0901_prices(tmp_path, pairs)


def test_opening_revaluation_requires_unchanged_fills_and_sourced_opening(tmp_path: Path) -> None:
    candidate = _candidate(tmp_path)
    fills = candidate / "fills.jsonl"
    fills.write_text("")
    receipt_path = candidate / "minute_curve_receipt.json"
    receipt = json.loads(receipt_path.read_text())
    receipt.update(accepted_09_01_strategy_and_13_30_endpoints_preserved=False,
                   accepted_13_30_endpoints_preserved=True,
                   opening_marks_revalued_at_completed_minute=True,
                   unchanged_fills_sha256=promotion._sha256(fills))
    receipt_path.write_text(json.dumps(receipt))
    result = promotion._validate_rebuild(candidate, expected_markets=MARKETS)
    assert result["minute_curve_validation"]["opening_marks_revalued_at_completed_minute"] is True
    fills.write_text("{}\n")
    with pytest.raises(RuntimeError, match="changed the accepted fills ledger"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)
    fills.write_text("")
    marks = candidate / "marks.jsonl"
    rows = [json.loads(line) for line in marks.read_text().splitlines()]
    rows[0].pop("valuation_source")
    marks.write_text("".join(json.dumps(row) + "\n" for row in rows))
    receipt["outputs"]["marks"]["sha256"] = promotion._sha256(marks)
    receipt_path.write_text(json.dumps(receipt))
    with pytest.raises(RuntimeError, match="without auditable historical"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_validate_rebuild_rejects_stale_daily_only_curve(tmp_path: Path) -> None:
    candidate = _candidate(tmp_path)
    receipt_path = candidate / "minute_curve_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["strategy"]["generated_rows"] = 3
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    with pytest.raises(RuntimeError, match="270 points per completed session"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_validate_rebuild_rejects_duplicate_minute_even_if_grid_is_complete(tmp_path: Path) -> None:
    candidate = _candidate(tmp_path)
    marks_path = candidate / "marks.jsonl"
    first = marks_path.read_text().splitlines()[0]
    with marks_path.open("a", encoding="utf-8") as handle:
        handle.write(first + "\n")
    receipt_path = candidate / "minute_curve_receipt.json"
    receipt = json.loads(receipt_path.read_text())
    receipt["outputs"]["marks"]["sha256"] = promotion._sha256(marks_path)
    receipt_path.write_text(json.dumps(receipt))
    with pytest.raises(RuntimeError, match="duplicate minute"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_validate_rebuild_rejects_unproved_interior_minute_price(
    tmp_path: Path,
) -> None:
    candidate = _candidate(tmp_path)
    marks_path = candidate / "marks.jsonl"
    rows = [json.loads(line) for line in marks_path.read_text().splitlines()]
    row = next(value for value in rows if value["minute"].endswith("09:02+08:00"))
    row.pop("valuation_source")
    marks_path.write_text(
        "".join(json.dumps(value) + "\n" for value in rows), encoding="utf-8"
    )
    receipt_path = candidate / "minute_curve_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["outputs"]["marks"]["sha256"] = promotion._sha256(marks_path)
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    with pytest.raises(RuntimeError, match="without auditable historical price"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_validate_rebuild_accepts_0901_official_open_contract(tmp_path: Path) -> None:
    candidate = _candidate(tmp_path)
    state_path = candidate / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    for mode in state["modes"].values():
        mode["entry_fill_policy"] = promotion.OFFICIAL_OPEN_ENTRY_POLICY
        mode["entry_fill_contract"] = promotion.OFFICIAL_OPEN_REPLAY_CONTRACT
    state_path.write_text(json.dumps(state), encoding="utf-8")

    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["replay_contract"] = {"entry": promotion.OFFICIAL_OPEN_REPLAY_CONTRACT}
    for row in receipt["sessions"][0]["modes"]:
        row["entry"] = {
            "entry_fill_policy": promotion.OFFICIAL_OPEN_ENTRY_POLICY,
            "entry_fill_count": 1,
            "entry_official_open_fill_count": 1,
            "entry_fill_is_synthetic": False,
        }
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    (candidate / "signals.jsonl").write_text(
        "".join(
            json.dumps(
                {
                    "market": market,
                    "recorded_at": "2026-08-13T09:01:00+08:00",
                    "entry_fill_policy": promotion.OFFICIAL_OPEN_ENTRY_POLICY,
                    "entry_price_offset_ticks": 0,
                    "filled_shares": 1_000,
                    "execution_price": 100.0,
                    "sizing_open_price": 100.0,
                    "counterfactual_open_price_fill": True,
                    "synthetic_fill": False,
                    "synthetic_fallback_fill": False,
                    "paper_market_fill": False,
                }
            )
            + "\n"
            for market in sorted(MARKETS)
        ),
        encoding="utf-8",
    )
    (candidate / "fills.jsonl").write_text(
        "".join(
            json.dumps(
                {
                    "market": market,
                    "purpose": "entry",
                    "fill_at": "2026-08-13T09:01:00+08:00",
                    "fill_contract": promotion.OFFICIAL_OPEN_REPLAY_CONTRACT,
                    "entry_fill_policy": promotion.OFFICIAL_OPEN_ENTRY_POLICY,
                    "entry_price_offset_ticks": 0,
                    "price": 100.0,
                    "counterfactual_open_price_fill": True,
                    "synthetic_fill": False,
                    "synthetic_fallback_fill": False,
                    "paper_market_fill": False,
                }
            )
            + "\n"
            for market in sorted(MARKETS)
        ),
        encoding="utf-8",
    )

    result = promotion._validate_rebuild(candidate, expected_markets=MARKETS)

    assert result["official_open_fills"] == 3
    assert result["signal_ledger_validation"]["fill_ledger_official_open_fills"] == 3
    assert result["synthetic_fallback_fills"] == 0


def test_validate_rebuild_accepts_0900_open_0901_kbar_close_contract(
    tmp_path: Path,
) -> None:
    candidate = _candidate(tmp_path)
    state_path = candidate / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    for mode in state["modes"].values():
        mode["entry_fill_policy"] = promotion.MINUTE_VWAP_0901_ENTRY_POLICY
        mode["entry_fill_contract"] = promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT
    state_path.write_text(json.dumps(state), encoding="utf-8")

    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["replay_contract"] = {"entry": promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT}
    for row in receipt["sessions"][0]["modes"]:
        row["entry"] = {
            "entry_fill_policy": promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
            "entry_fill_count": 1,
            "entry_0901_vwap_fill_count": 0,
            "entry_0901_close_fill_count": 1,
            "entry_0901_minute_price_fill_count": 1,
            "entry_official_open_fill_count": 0,
            "entry_fill_is_synthetic": False,
        }
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    common = {
        "entry_fill_policy": promotion.MINUTE_VWAP_0901_ENTRY_POLICY,
        "minute_kbar_volume_lots": 2.0,
        "sizing_nav_twd": 10_000_000.0,
        "filled_weight_basis": "session_start_account_nav",
        "entry_price_offset_ticks": 0,
        "counterfactual_0901_price_fill": True,
        "counterfactual_open_price_fill": False,
        "synthetic_fill": False,
        "synthetic_fallback_fill": False,
        "paper_market_fill": False,
    }
    (candidate / "signals.jsonl").write_text(
        "".join(
            json.dumps(
                {
                    **common,
                    "market": market,
                    "recorded_at": "2026-08-13T09:01:00+08:00",
                    "filled_shares": 1_000,
                    "execution_price": 101.0,
                    "sizing_open_price": 100.0,
                    "entry_price_source": "fixture_0901_minute_close",
                    "entry_price_method": "minute_close",
                }
            )
            + "\n"
            for market in sorted(MARKETS)
        ),
        encoding="utf-8",
    )
    (candidate / "fills.jsonl").write_text(
        "".join(
            json.dumps(
                {
                    **common,
                    "market": market,
                    "purpose": "entry",
                    "fill_at": "2026-08-13T09:01:00+08:00",
                    "fill_contract": promotion.MINUTE_PRICE_0901_REPLAY_CONTRACT,
                    "price": 101.0,
                    "entry_price_method": "minute_close",
                }
            )
            + "\n"
            for market in sorted(MARKETS)
        ),
        encoding="utf-8",
    )

    result = promotion._validate_rebuild(candidate, expected_markets=MARKETS)

    assert result["minute_vwap_0901_fills"] == 0
    assert result["minute_price_0901_fills"] == 3
    assert result["signal_ledger_validation"][
        "fill_ledger_minute_price_0901_fills"
    ] == 3


def test_validate_rebuild_rejects_blocked_registration(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="register_result='blocked'"):
        promotion._validate_rebuild(
            _candidate(tmp_path, register_result="blocked"),
            expected_markets=MARKETS,
        )


def test_validate_rebuild_rejects_legacy_synthetic_open_tick(tmp_path: Path) -> None:
    candidate = _candidate(tmp_path)
    state_path = candidate / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    state["modes"]["mode_a"]["entry_fill_policy"] = "synthetic_open_tick"
    state["modes"]["mode_a"]["entry_fill_is_synthetic"] = True
    state_path.write_text(json.dumps(state), encoding="utf-8")

    with pytest.raises(RuntimeError, match="cannot be promoted"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)


def test_validate_rebuild_accepts_explicit_hybrid_fallback_contract(
    tmp_path: Path,
) -> None:
    candidate = _candidate(tmp_path)
    state_path = candidate / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    for mode in state["modes"].values():
        mode["entry_fill_policy"] = promotion.HYBRID_ENTRY_POLICY
        mode["entry_fill_is_synthetic"] = True
    state_path.write_text(json.dumps(state), encoding="utf-8")

    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["replay_contract"] = {"entry": promotion.HYBRID_REPLAY_CONTRACT}
    for row in receipt["sessions"][0]["modes"]:
        row["entry"] = {
            "entry_fill_policy": promotion.HYBRID_ENTRY_POLICY,
            "entry_fill_count": 2,
            "entry_best_quote_fill_count": 1,
            "entry_synthetic_fallback_fill_count": 1,
            "entry_fill_is_synthetic": True,
        }
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    signal_rows = []
    for market in sorted(MARKETS):
        signal_rows.extend(
            [
                {
                    "market": market,
                    "session_date": "2026-08-13",
                    "entry_fill_policy": promotion.HYBRID_ENTRY_POLICY,
                    "filled_shares": 1_000,
                    "side": "long",
                    "execution_price": 101.0,
                    "ask": 101.0,
                    "top_book_capacity_shares": 2_000,
                    "status": "ready",
                    "synthetic_fill": False,
                    "synthetic_fallback_fill": False,
                    "historical_source_quote_at": "2026-08-13T09:00:07+08:00",
                },
                {
                    "market": market,
                    "session_date": "2026-08-13",
                    "entry_fill_policy": promotion.HYBRID_ENTRY_POLICY,
                    "filled_shares": 1_000,
                    "side": "long",
                    "execution_price": 100.5,
                    "sizing_open_price": 100.0,
                    "upper_limit": 110.0,
                    "lower_limit": 90.0,
                    "status": "forced_synthetic_fill",
                    "entry_price_offset_ticks": 1,
                    "entry_price_source": (
                        "official_daily_session_open:adverse_one_legal_tick_fallback"
                    ),
                    "synthetic_fill": True,
                    "synthetic_fallback_fill": True,
                },
            ]
        )
    (candidate / "signals.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in signal_rows),
        encoding="utf-8",
    )

    result = promotion._validate_rebuild(candidate, expected_markets=MARKETS)

    assert result["best_quote_fills"] == 3
    assert result["synthetic_fallback_fills"] == 3


def test_validate_rebuild_accepts_explicit_current_open_counterfactual(
    tmp_path: Path,
) -> None:
    candidate = _candidate(tmp_path)
    current_date = datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    state_path = candidate / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    for mode in state["modes"].values():
        mode.update(
            {
                "session_date": current_date,
                "engine_status": "active",
                "counterfactual_open_replay": True,
                "entry_fill_contract": (
                    "retrospective_observed_best_quote_counterfactual"
                ),
                "entry_fill_is_synthetic": False,
                "positions": {
                    "2330": {
                        "signed_shares": 1000,
                        "entry_price": 1005.0,
                        "sizing_open_price": 1000.0,
                        "counterfactual_open_replay": True,
                        "entry_fill_is_synthetic": False,
                    }
                },
            }
        )
    state_path.write_text(json.dumps(state), encoding="utf-8")
    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["sessions"][0]["session_date"] = current_date
    receipt["sessions"][0]["close"] = {
        "status": "current_session_left_open_for_live_service"
    }
    for row in receipt["sessions"][0]["modes"]:
        row.pop("after_close")
        row["entry"] = {"engine_status": "active", "open_position_rows": 1}
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    result = promotion._validate_rebuild(
        candidate,
        expected_markets=MARKETS,
        allow_current_open_session=True,
    )

    assert result["current_open_session"] == current_date
    assert result["final_open_positions"] == {market: 1 for market in sorted(MARKETS)}


def test_validate_rebuild_accepts_current_paper_market_tick_fallback(
    tmp_path: Path,
) -> None:
    candidate = _candidate(tmp_path)
    current_date = datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    state_path = candidate / "state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    for mode in state["modes"].values():
        mode.update(
            {
                "session_date": current_date,
                "engine_status": "active",
                "counterfactual_open_replay": True,
                "entry_fill_policy": promotion.PAPER_MARKET_ENTRY_POLICY,
                "entry_fill_contract": promotion.PAPER_MARKET_REPLAY_CONTRACT,
                "entry_fill_is_synthetic": True,
                "positions": {
                    "2330": {
                        "signed_shares": 1_000,
                        "entry_price": 100.5,
                        "sizing_open_price": 100.0,
                        "counterfactual_open_replay": True,
                        "entry_fill_is_synthetic": True,
                    }
                },
            }
        )
    state_path.write_text(json.dumps(state), encoding="utf-8")

    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["replay_contract"] = {"entry": promotion.PAPER_MARKET_REPLAY_CONTRACT}
    receipt["sessions"][0]["session_date"] = current_date
    receipt["sessions"][0]["close"] = {
        "status": "current_session_left_open_for_live_service"
    }
    for row in receipt["sessions"][0]["modes"]:
        row.pop("after_close")
        row["entry"] = {
            "engine_status": "active",
            "open_position_rows": 1,
            "entry_fill_policy": promotion.PAPER_MARKET_ENTRY_POLICY,
            "entry_fill_count": 1,
            "entry_best_quote_fill_count": 0,
            "entry_synthetic_fallback_fill_count": 1,
            "entry_fill_is_synthetic": True,
        }
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    signal_rows = [
        {
            "market": market,
            "session_date": current_date,
            "entry_fill_policy": promotion.PAPER_MARKET_ENTRY_POLICY,
            "requested_shares": 1_000,
            "filled_shares": 1_000,
            "side": "long",
            "execution_price": 100.5,
            "sizing_open_price": 100.0,
            "upper_limit": 110.0,
            "lower_limit": 90.0,
            "status": "forced_synthetic_fill",
            "entry_price_offset_ticks": 1,
            "entry_price_source": (
                "official_daily_session_open:adverse_one_legal_tick_fallback"
            ),
            "synthetic_fill": True,
            "synthetic_fallback_fill": True,
            "paper_market_fill": True,
        }
        for market in sorted(MARKETS)
    ]
    (candidate / "signals.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in signal_rows),
        encoding="utf-8",
    )

    result = promotion._validate_rebuild(
        candidate,
        expected_markets=MARKETS,
        allow_current_open_session=True,
    )

    assert result["synthetic_fallback_fills"] == 3
    assert result["final_open_positions"] == {market: 1 for market in sorted(MARKETS)}


def test_validate_rebuild_rejects_current_open_without_explicit_flag(
    tmp_path: Path,
) -> None:
    candidate = _candidate(tmp_path)
    receipt_path = candidate / "rebuild_receipt.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    receipt["sessions"][0]["close"] = {
        "status": "current_session_left_open_for_live_service"
    }
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    with pytest.raises(RuntimeError, match="not settled at official close"):
        promotion._validate_rebuild(candidate, expected_markets=MARKETS)
