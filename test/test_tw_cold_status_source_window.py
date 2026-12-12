import json
from datetime import date
from stockagent.live import paper_journal as journal
from stockagent.live import tw_day_trade_dashboard as dash


def test_diagnostic_source_window_survives_missing_http_cache_but_not_source_or_roster_change(tmp_path,monkeypatch):
    root=tmp_path/"state"
    root.mkdir()
    day=date(2026,12,1).isoformat()
    opening=root/"opening_signal_latency.jsonl"
    latency=root/"latency.jsonl"
    opening.write_bytes(b'{}\ninvalid json\n')
    latency.write_bytes(b'{}\n')
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV,raising=False)
    expected=dash.dashboard_opening_diagnostics(root,day,["m"])
    assert expected[2]["integrity"]["malformed_lines"]==1
    assert dash.dashboard_opening_diagnostics(root,day,["m"],publish_catalog=True)==expected
    seen=[]
    original=dash.dashboard_opening_attempt_rows
    def observe(state):
        seen.append(state)
        return original(state)
    monkeypatch.setattr(dash,"dashboard_opening_attempt_rows",observe)
    assert dash.dashboard_opening_diagnostics(root,day,["m"])==expected and not seen
    assert dash.dashboard_opening_diagnostics(root,day,["other"])[1]==["other"] and len(seen)==1
    opening.write_bytes(b'{}\n{}\n')
    revised=dash.dashboard_opening_diagnostics(root,day,["m"])
    assert revised[2]["integrity"]["malformed_lines"]==0 and len(seen)==2
    assert dash.dashboard_opening_diagnostics(root,day,["m"],publish_catalog=True)==revised
    slot=dash._event_catalog_path(root/"orders.jsonl").with_name("opening-diagnostics.v1")
    slot.write_bytes(b"broken")
    assert dash.dashboard_opening_diagnostics(root,day,["m"])==revised and len(seen)==3
    latency.unlink()
    assert dash.dashboard_opening_diagnostics(root,day,["m"],publish_catalog=True) is None


def test_status_span_catalog_never_aliases_date_policies(tmp_path,monkeypatch):
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV,raising=False)
    root=tmp_path/"paper"
    root.mkdir()
    source=root/"marks.jsonl"
    source.write_text(json.dumps({"recorded_at":"2026-11-30T16:03:22+00:00"})+"\n")
    journal.publish_snapshot(source,operation="seed")
    dash.maintain_event_session_index(source)
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    assert sorted(dash._ledger_session_index(source,recorded_at_fallback=True).spans)==["2026-12-01"]
    assert dash._event_catalog_seed(source,stat=source.stat(),recorded_at_fallback=False) is None
    assert not dash._ledger_session_index(source,recorded_at_fallback=False).spans
