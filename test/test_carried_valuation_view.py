from datetime import datetime, timedelta
import hashlib
import json

import pytest

from stockagent.live import carried_valuation_view as view
from stockagent.live.tw_day_trade_service_sync import paper_journal_generations


def fixture(root):
    market, prior, day = "tw_day_trade_100m", "2026-11-27", "2026-11-30"
    archive = root / "position_history" / prior / (market + ".json")
    archive.parent.mkdir(parents=True)
    archive.write_text("{}")
    for name in (*view.ECONOMIC, "marks.jsonl", "benchmark_marks.jsonl"):
        (root / name).touch()
    (root / "state.json").write_text(json.dumps({"enabled_markets": [market], "simulation_only": True}))
    start = datetime.fromisoformat(day + "T09:01+08:00")
    rows = [{"market": market, "minute": (start + timedelta(minutes=i)).isoformat(timespec="minutes"),
             "session_date": day, "recorded_at": "2026-12-01T16:01:00+08:00", "initial_capital_twd": 100.,
             "total_equity_twd": 110., "valuation_stale": True, "valuation_only": True,
             "historical_minute_replay": True, "valuation_source": view.CONTRACT, "simulation_only": True,
             **dict.fromkeys(("production_order_possible", "execution_evidence_complete", "broker_fill",
                              "exchange_fill", "valuation_executable"), False)} for i in range(270)]
    proof = {"market": market, "session_date": day, "previous_session": prior, "contract": view.CONTRACT,
             "constructed_at": rows[0]["recorded_at"], "archive_sha256": hashlib.sha256(b"{}").hexdigest(),
             "source_generation": paper_journal_generations(root, names=view.ECONOMIC), "orders": 0, "fills": 0,
             "execution_evidence_complete": False, "status": "retained_carry_candidate_validated_not_applied"}
    return market, day, proof, rows, dict.fromkeys(view.ECONOMIC, view.digest([]))


def test_chart_does_not_fabricate_a_fill_or_disappear_on_an_unrelated_append(tmp_path):
    root = tmp_path / "account"
    market, day, proof, rows, activity = fixture(root)
    sha = view.publish(root, proof, rows, activity)
    assert view.accepted(root) == {day: {market: sha}}
    before = view.head_path(root).stat().st_ino
    rows[0]["recorded_at"] = "2026-12-02T09:30:00+08:00"
    assert view.publish(root, proof, rows, activity) == sha and view.head_path(root).stat().st_ino == before
    assert len(list(view.head_path(root).parent.glob("*.json"))) == 2
    assert not (root / "fills.jsonl").read_bytes()
    for d in ("2026-12-01", day):
        with (root / "events.jsonl").open("a") as out:
            out.write(json.dumps({"session_date": d, "market": market, "event": "example"}) + "\n")
        assert bool(view.accepted(root)) == (d != day)


def test_history_uses_native_whole_session_before_estimates_and_rejects_corruption(tmp_path):
    from stockagent.live.tw_day_trade_dashboard import build_dashboard_history_snapshot

    root = tmp_path / "account"
    market, day, proof, rows, activity = fixture(root)
    sha = view.publish(root, proof, rows, activity)
    def snapshot():
        return build_dashboard_history_snapshot(state_dir=root, range_key="all", resolution="1m",
            start_date=day, end_date=day, use_memory_cache=False, use_persistent_cache=False)
    built = snapshot()
    assert built["historical_minute_replay_points"] == 270 and built["raw_points_in_range"] == 270
    native = dict(rows[0], historical_minute_replay=False, valuation_source="native", total_equity_twd=111.)
    (root / "marks.jsonl").write_text(json.dumps(native) + "\n")
    assert snapshot()["raw_points_in_range"] == 1
    (view.head_path(root).parent / (sha + ".json")).write_text("[]")
    assert view.accepted(root) == {} and snapshot()["raw_points_in_range"] == 1


def test_native_after_book_uses_both_original_immutable_references(tmp_path):
    root = tmp_path / "account"
    market, day, proof, rows, activity = fixture(root)
    (root/"position_history"/proof["previous_session"]/(market+".json")).unlink()
    decision_id = "e"*32
    raw, document = b"receipt", b"actual paper decision"
    sha = hashlib.sha256(document).hexdigest()
    for name, value in (("financial_commits/"+decision_id+".json",raw),("mode_snapshots/"+sha+".json",document)):
        path = root/name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(value)
    proof.update(financial_decision_id=decision_id,financial_decision_sha256=sha,
                 archive_sha256=hashlib.sha256(raw).hexdigest())
    key = view.publish(root,proof,rows,activity)
    assert view.accepted(root) == {day:{market:key}}
    (root/"mode_snapshots"/(sha+".json")).write_bytes(b"changed")
    assert not view.accepted(root)


def test_an_intervening_economic_revision_invalidates_a_multiple_day_estimate(tmp_path):
    root = tmp_path/"account"
    market, day, proof, rows, activity = fixture(root)
    old = root/"position_history"/proof["previous_session"]
    old.rename(old.with_name("2026-11-26"))
    proof.update(previous_session="2026-11-26",activity_sessions=["2026-11-26","2026-11-27",day])
    view.publish(root,proof,rows,activity)
    assert market in view.accepted(root)[day]
    (root/"orders.jsonl").write_text(json.dumps({"session_date":"2026-11-27","market":market,"quantity":1000})+"\n")
    assert not view.accepted(root)


def test_window_activity_filters_markets_without_changing_legacy_digest(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    first, second = "2026-12-01", "2026-12-02"
    selected = "tw_day_trade_100m"
    unrelated = "tw_day_trade_multi_basis"
    rows = {first: [{"market": selected, "index": 1, "note": "期"}],
            second: [{"market": unrelated, "index": 2},
                     {"market": selected, "index": 3}, {"market": selected, "index": 4}]}
    calls = []

    def read(path, days, bound, **options):
        calls.append((path.name, days, bound, options["recorded_at_fallback"]))
        return {day: rows[day] for day in days}

    monkeypatch.setattr(dashboard, "_rows_for_sessions", read)
    monkeypatch.setattr(view, "source_token", lambda _: "window-source")
    days, markets = (first, second), (selected, "tw_day_trade_without_rows")
    computed = view._dated_activity(tmp_path, days, markets, "window-source")
    assert calls == [(name, days, None, name == "events.jsonl")
                     for name in view.ECONOMIC]
    for market, activity in computed.items():
        original = view.digest([row for day in days for row in rows[day] if row["market"] == market])
        assert activity == dict.fromkeys(view.ECONOMIC, original)
    monkeypatch.setattr(view, "source_token", lambda _: "newer-source")
    with pytest.raises(OSError, match="journal changed"):
        view._dated_activity(tmp_path, days, markets, "stale-source")


def test_carried_proof_restores_from_disk_only_for_unchanged_economic_spans(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    root, cache = tmp_path / "account", tmp_path / "reader-cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    market, day, proof, rows, activity = fixture(root)
    sha = view.publish(root, proof, rows, activity)
    journal = root / "events.jsonl"
    unrelated = json.dumps({"session_date": "2026-12-01", "market": market, "side": "long"}) + "\n"
    journal.write_text(unrelated)
    assert view.accepted(root) == {day: {market: sha}}
    memo = view._proof_path(root)
    assert memo.stat().st_mode & 0o777 == 0o600

    calls = []
    read = dashboard._rows_for_sessions
    monkeypatch.setattr(dashboard, "_rows_for_sessions", lambda *a, **k: calls.append(a[0]) or read(*a, **k))
    view._dated_activity.cache_clear()
    dashboard._LEDGER_SESSION_INDEX_CACHE.clear()
    assert view.accepted(root) == {day: {market: sha}}
    with journal.open("a") as handle:
        handle.write(unrelated)
    assert view.accepted(root) == {day: {market: sha}}
    assert not calls, "an append outside the covered windows must reuse the proof"

    with journal.open("a") as handle:
        handle.write(unrelated.replace("2026-12-01", day))
    assert view.accepted(root) == {}
    assert len(calls) == len(view.ECONOMIC), "a late record in the covered day must be checked"

    calls.clear()
    journal.write_text(journal.read_text().replace(day, "2026-12-02"))
    assert view.accepted(root) == {day: {market: sha}}
    assert len(calls) == len(view.ECONOMIC), "a same-size rewrite has a new lineage"
