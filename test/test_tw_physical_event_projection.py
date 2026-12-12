import json
import pytest
from stockagent.live import paper_journal as j
from stockagent.live import tw_day_trade_dashboard as d


def record(day, symbol):
    return (json.dumps({"session_date":day,"symbol":symbol,"market":"test","quantity":1000,
                        "price":10.5,"recorded_at":day+"T09:01:00+08:00"})+"\n").encode()


def test_interleaved_days_keep_physical_order_and_append_only_new_bytes(tmp_path,monkeypatch):
    root=tmp_path/"paper";root.mkdir()
    a,b="2026-11-30","2026-12-01"
    source=root/"orders.jsonl"
    source.write_bytes(record(a,"first")+record(b,"middle")+record(a,"last"))
    j.publish_snapshot(source,operation="seed")
    proof=d.maintain_physical_event_projection(source)
    assert proof["new_rows"]==3
    before,files=d._physical_event_manifest(source)
    index=d._ledger_session_index(source,recorded_at_fallback=False)
    assert len(index.spans[a])==2
    assert d._physical_event_frames(source,index,[a,b])[0]["symbol"].to_list()==["first","middle","last"]
    extra=record(a,"latest")
    j.append_paper_journal(source,extra)
    after=d._ledger_session_index(source,recorded_at_fallback=False)
    assert d._physical_event_frames(source,after,[a]) is None
    proof=d.maintain_physical_event_projection(source)
    assert proof["new_bytes"]==len(extra) and proof["new_rows"]==1
    assert d._physical_event_manifest(source)[0]["segments"][0]==before["segments"][0]
    assert [v for frame in d._physical_event_frames(source,after,[a]) for v in frame["symbol"]]==["first","last","latest"]
    assert d.maintain_physical_event_projection(source)["new_bytes"]==0
    files[0][0].write_bytes(b"corrupt")
    assert d._physical_event_frames(source,after,[a]) is None


def test_owned_writer_restores_identical_corrupt_derived_object_without_overwriting_financial_source(tmp_path):
    p=tmp_path/"ledger"/"orders.jsonl";p.parent.mkdir()
    p.write_bytes(record("2026-12-01","A"));j.publish_snapshot(p,operation="seed")
    before=d.metadata_signature(p.stat())
    expected=d.maintain_physical_event_projection(p)
    _,files=d._physical_event_manifest(p)
    member=files[0][0]
    member.write_bytes(b"broken derivative")
    assert d._physical_event_manifest(p) is None
    assert d.maintain_physical_event_projection(p)["head"]==expected["head"]
    assert d._physical_event_manifest(p) and d.metadata_signature(p.stat())==before
    assert [x.read_bytes() for x in member.parent.glob(".rejected-*")]==[b"broken derivative"]


def test_replaced_or_partial_generation_never_certifies_old_members(tmp_path):
    root=tmp_path/"paper";root.mkdir()
    p=root/"fills.jsonl";p.write_bytes(record("2026-11-30","old")*3)
    j.publish_snapshot(p,operation="seed")
    d.maintain_physical_event_projection(p)
    p.write_bytes(record("2026-12-01","new"));j.publish_snapshot(p,operation="replace")
    proof=d.maintain_physical_event_projection(p)
    assert proof["new_rows"]==1 and proof["segments"]==1
    j.append_paper_journal(p,b'{"bad":1}')
    with pytest.raises(ValueError,match="partial"):
        d.maintain_physical_event_projection(p)
    head=d._physical_event_manifest(p)[0]["head"]
    assert head==proof["head"] and head!=j.head_for_source_generation(p,d.metadata_signature(p.stat()))


@pytest.mark.parametrize("mode,symbol,offset", [("all","",0),("all","",1),("test","A",1)])
def test_complete_projection_pages_match_original_order_and_fills(tmp_path,monkeypatch,mode,symbol,offset):
    root=tmp_path/"paper";root.mkdir()
    d0,d1="2026-11-27","2026-11-30"
    (root/"state.json").write_text(json.dumps({"enabled_markets":["test"],"modes":{}}))
    monkeypatch.delenv(d._LEDGER_SESSION_INDEX_CACHE_ENV,raising=False)
    monkeypatch.setattr(d,"_COLUMNAR_LEDGER_MIN_BYTES",0)
    for name in ("orders.jsonl","fills.jsonl"):
        records=[]
        for i,(day,sym) in enumerate([(d1,"B"),(d0,"B"),(d1,"A"),(d0,"A"),(d1,"A"),(d0,"B"),(d1,"A")]):
            row=json.loads(record(day,sym))
            row.update({"purpose":"close","quantity":i+1})
            records.append(json.dumps(row).encode()+b"\n")
        p=root/name;p.write_bytes(b"".join(records+[records[0]]))
        j.publish_snapshot(p,operation="seed")
    query=dict(state_dir=root,start_date=d0,end_date=d1,mode=mode,symbol=symbol,offset=offset,limit=3)
    expected=d.build_dashboard_event_page(**query)
    for name in ("orders.jsonl","fills.jsonl"):
        d.maintain_physical_event_projection(root/name)
    d._EVENT_PAGE_CACHE.clear()
    actual=d.build_dashboard_event_page(**query)
    for key in ("rows","total","order_total","fill_total","has_more","record_counts","source_rows_scanned"):
        assert actual[key]==expected[key],key
    assert all(actual["source_projection_complete"].values())
