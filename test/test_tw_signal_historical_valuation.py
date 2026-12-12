"""Historical signal economics must not depend on the position-table page."""
import hashlib
import json
from pathlib import Path

import pytest

from stockagent.live import tw_day_trade_dashboard as dashboard


def _committed_tail_fixture(root, *, count=1):
    day="2026-11-11"
    signal="mode-2026-11-11T09:00:00+08:00-accepted"
    state={"modes":{"mode":{"session_date":day,"signal_id":signal,"target_symbol_count":count}}}
    row={"session_date":day,"market":"mode","signal_id":signal,"symbol":"2330"}
    return state,row


def test_latest_committed_query_ignores_only_provably_other_revision_bytes(tmp_path):
    state,row=_committed_tail_fixture(tmp_path)
    other=b'{"signal_id":"orphan-revision",{"action":"BUY","signal_id":"another-orphan"}'
    raw=json.dumps(row).encode()+b"\n"+other+b"\n"
    path=tmp_path/"signals.jsonl"
    path.write_bytes(raw)
    result=dashboard._latest_committed_signal_rows(tmp_path,state,day=row["session_date"],mode="mode",maximum_scan_rows=10)
    assert result==[row]
    assert path.read_bytes()==raw  # A scoped read is not corruption repair or a commit.


@pytest.mark.parametrize("kind",["selected","unknown_header","escaped_identity"])
def test_latest_committed_query_keeps_ambiguous_or_selected_corruption_strict(tmp_path,kind):
    state,row=_committed_tail_fixture(tmp_path)
    if kind=="selected":
        bad=b'{"signal_id":'+json.dumps(row["signal_id"]).encode()+b',{"action":"BUY"}'
    elif kind=="unknown_header":
        bad=b'{broken-json}'
    else:
        bad=b'{"signal_id":"\\u006dode-escaped-orphan",{"action":"BUY"}'
    (tmp_path/"signals.jsonl").write_bytes(json.dumps(row).encode()+b"\n"+bad+b"\n")
    with pytest.raises(ValueError):
        dashboard._latest_committed_signal_rows(tmp_path,state,day=row["session_date"],mode="mode",maximum_scan_rows=10)


def test_latest_committed_query_never_calls_missing_rows_complete(tmp_path):
    state,row=_committed_tail_fixture(tmp_path,count=2)
    (tmp_path/"signals.jsonl").write_bytes(json.dumps(row).encode()+b'\n{"signal_id":"uncommitted",{}}\n')
    assert dashboard._latest_committed_signal_rows(tmp_path,state,day=row["session_date"],mode="mode",maximum_scan_rows=10) is None


def test_latest_committed_query_decodes_escaped_valid_selected_identity(tmp_path):
    state,row=_committed_tail_fixture(tmp_path)
    text=json.dumps(row).replace('"signal_id": "mode','"signal_id": "\\u006dode')
    (tmp_path/"signals.jsonl").write_text(text+"\n")
    assert dashboard._latest_committed_signal_rows(tmp_path,state,day=row["session_date"],mode="mode",maximum_scan_rows=10)==[row]


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


@pytest.fixture
def archived(tmp_path):
    root=tmp_path/"paper"
    write(root/"state.json", {"enabled_markets":["mode_a"], "modes":{"mode_a":{
        "market":"mode_a","session_date":"2026-11-10","initial_capital_twd":2000000,"positions":{}}}})
    signal={"market":"mode_a","symbol":"2330","session_date":"2026-06-05","signal_id":"original",
        "target_weight":0.5,"filled_shares":1000,"requested_shares":1000,"status":"ready"}
    (root/"signals.jsonl").write_text(json.dumps(signal)+"\n",encoding="utf-8")
    position={"position_id":"acquisition","market":"mode_a","symbol":"2330","session_date":"2026-06-05",
        "signal_id":"original","filled_shares":1000,"signed_shares":0,"entry_price":100.,
        "entry_at":"2026-06-05T09:01:00+08:00","exit_price":101.,"exit_at":"2026-06-05T13:30:00+08:00",
        "realized_net_pnl_twd":125.,"private_token":"never-publish"}
    path=root/"position_history/2026-06-05/mode_a.json"
    write(path,{"session_date":"2026-06-05","positions":[position]})
    return root,signal,position,path


def page(root):
    return dashboard.build_dashboard_signal_page(state_dir=root,start_date="2026-01-01",
        end_date="2026-11-10",mode="mode_a",limit=1)


def test_historical_signal_gets_exact_ledger_valuation_without_position_page(archived,monkeypatch):
    root,signal,position,path=archived
    before=hashlib.sha256((root/"signals.jsonl").read_bytes()).hexdigest()
    monkeypatch.setattr(dashboard,"_position_history_index",lambda *_:pytest.fail("terminal day archive needs no global index"))
    row=page(root)["rows"][0]
    assert row["position"]["contract"]=="signal_ledger_valuation_v1"
    assert row["position"]["realized_net_pnl_twd"]==125.
    assert row["position"]["unrealized_net_pnl_twd"]==0.
    assert row["position"]["signal_id"]==signal["signal_id"]
    assert "private_token" not in row["position"]
    assert hashlib.sha256((root/"signals.jsonl").read_bytes()).hexdigest()==before


def test_archive_valuation_update_refreshes_only_cached_page(archived,monkeypatch):
    root,signal,position,path=archived
    assert page(root)["rows"][0]["position"]["realized_net_pnl_twd"]==125.
    monkeypatch.setattr(dashboard,"_rows_for_sessions",lambda *_args,**_kwargs:pytest.fail("must not reparse signal history"))
    position["realized_net_pnl_twd"]=250.
    write(path,{"session_date":"2026-06-05","positions":[position]})
    assert page(root)["rows"][0]["position"]["realized_net_pnl_twd"]==250.


def test_different_signal_revision_is_never_joined_by_stock_alone(archived):
    root,signal,position,path=archived
    position["signal_id"]="different-revision"
    write(path,{"session_date":"2026-06-05","positions":[position]})
    assert "position" not in page(root)["rows"][0]


def test_current_opening_page_never_scans_archived_positions(archived,monkeypatch):
    root,signal,position,path=archived
    signal["session_date"]="2026-11-10"
    (root/"signals.jsonl").write_text(json.dumps(signal)+"\n",encoding="utf-8")
    monkeypatch.setattr(dashboard,"_historical_positions",lambda *_args,**_kwargs:pytest.fail("opening must remain state-only"))
    monkeypatch.setattr(dashboard,"_position_history_index",lambda *_args,**_kwargs:pytest.fail("opening must not build history index"))
    assert "position" not in page(root)["rows"][0]


def test_carry_uses_latest_canonical_acquisition_not_earlier_open_snapshot(archived):
    root,signal,position,path=archived
    position["signed_shares"]=1000
    position["realized_net_pnl_twd"]=0.
    position["last_complete_net_pnl_twd"]=-10.
    write(path,{"session_date":"2026-06-05","positions":[position]})
    closed={**position,"signed_shares":0,"realized_net_pnl_twd":345.}
    write(root/"position_history/2026-06-08/mode_a.json",{"session_date":"2026-06-08","positions":[closed]})
    value=page(root)["rows"][0]["position"]
    assert value["signed_shares"]==0 and value["realized_net_pnl_twd"]==345.


def test_archive_change_during_read_is_rejected(archived,monkeypatch):
    root,signal,position,path=archived
    original=dashboard._historical_positions
    def moving(*args,**kwargs):
        rows=original(*args,**kwargs)
        write(path,{"session_date":"2026-06-05","positions":[{**position,"realized_net_pnl_twd":999.}]})
        return rows
    monkeypatch.setattr(dashboard,"_historical_positions",moving)
    with pytest.raises(dashboard.DashboardSnapshotChanged,match="archived"):
        page(root)


def test_mode_scoped_position_index_ignores_unrelated_payloads_and_keeps_carry(archived,monkeypatch):
    root,signal,position,path=archived
    unrelated=root/"position_history/2026-06-05/other.json"
    write(unrelated,{"session_date":"2026-06-05","positions":[{**position,"market":"other","position_id":"other"}]})
    original=dashboard._object
    def only_selected(path,*args,**kwargs):
        assert Path(path)!=unrelated, "a selected-mode page must not decode another model's history"
        return original(path,*args,**kwargs)
    monkeypatch.setattr(dashboard,"_object",only_selected)
    positions=dashboard.build_dashboard_position_page(state_dir=root,start_date="2026-01-01",
        end_date="2026-11-10",mode="mode_a",limit=100)
    assert positions["total"]==1
    assert positions["rows"][0]["position_id"]=="acquisition"


def test_missing_archive_published_later_invalidates_valuation_not_signal_query(archived,monkeypatch):
    root,signal,position,path=archived
    signal["filled_shares"]=0
    (root/"signals.jsonl").write_text(json.dumps(signal)+"\n",encoding="utf-8")
    saved=path.read_bytes()
    path.unlink()
    assert "position" not in page(root)["rows"][0]
    path.write_bytes(saved)
    monkeypatch.setattr(dashboard,"_rows_for_sessions",lambda *_args,**_kwargs:pytest.fail("must not reload signal history"))
    row=page(root)["rows"][0]
    assert row["position"]["realized_net_pnl_twd"]==125.
    assert row["filled_shares"]==1000


@pytest.mark.parametrize("rewrite", [False, True])
def test_verified_diagnostic_tail_keeps_asof_only_after_complete_prefix_proof(tmp_path,monkeypatch,rewrite):
    path=tmp_path/"diagnostic.jsonl"
    path.write_text('{"i":1}\n{"i":2}\n')
    original=dashboard._read_jsonl_tail
    cold=[]
    def racing(*args,**kwargs):
        cold.append(1)
        result=original(*args,**kwargs)
        if len(cold)==1:
            body=path.read_bytes()
            if rewrite:body=body.replace(b'"i":1',b'"i":9')
            path.write_bytes(body+b'{"i":3}\n')
        return result
    monkeypatch.setattr(dashboard,"_read_jsonl_tail",racing)
    assert [row["i"] for row in dashboard._tail(path,10,verified_append=True)]==[1,2]
    assert [row["i"] for row in dashboard._tail(path,10,verified_append=True)]==([9,2,3] if rewrite else [1,2,3])
    assert len(cold)==(2 if rewrite else 1)
