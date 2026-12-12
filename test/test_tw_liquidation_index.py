from collections import Counter
from datetime import datetime, date
import io
import json
from pathlib import Path
import tarfile

import pytest

from downloader.tw_liquidation_archive import archive_pass, catalog, documents, withdrawn_ids
from downloader.tw_liquidation_index import Store, TZ, REMOVED, RULES
from downloader.tw_liquidation_projection import build_snapshot, write_if_changed
from downloader.tw_liquidation_sources import Listing, digest

NOW=datetime(2026,11,29,1,0,tzinfo=TZ)
JID="TPHV,112,金上,18,20241015,1"
FOI=Listing("foi","1040014731","104年評字第001846號","2016-03-25")
BODY="經雙方不爭執，臺指選擇權部位由期貨商於交易日代為沖銷。"*5
CAT=[{"title":"202609裁判書","filesets":[{"fileSetId":123,"resourceFormat":"RAR","resourceDescription":"202609--(20261116Update)"}]},
     {"title":"Delete-Infor","filesets":[{"fileSetId":124,"resourceFormat":"CSV","resourceDescription":"Delete-Infor"}]}]


def test_edition_probe_retries_one_connect_timeout_only(monkeypatch):
    from downloader import tw_liquidation_sources as sources
    probe = sources.Sources()
    attempts = []
    def interrupted(method, url, **options):
        attempts.append((method, url))
        raise sources.requests.exceptions.ConnectTimeout()
    monkeypatch.setattr(probe,'request',interrupted)
    monkeypatch.setattr(sources,'sleep',lambda _:None)
    with pytest.raises(sources.requests.exceptions.ConnectTimeout):
        probe.landing()
    assert attempts == [('GET',sources.FOI)] * 2
    monkeypatch.setattr(probe,'request',lambda *a,**k: (403,{},b''))
    with pytest.raises(ValueError,match='landing unavailable'):
        probe.landing()


class MockSource:
    def __init__(self):
        self.edition="2026-10-09";self.catalogs=0;self.pdf_calls=0;self.pdf_code=200
        self.response={"JID":JID,"JFULLX":{"JFULLTYPE":"text","JFULLCONTENT":BODY}}
        self.day="2026-11-22";self.ids=[JID];self.api_calls=[]
    def landing(self):return self.edition,{}
    def foi_catalog(self,form,today):
        self.catalogs+=1
        return {FOI.key:FOI},[("product","2012-01-01",today.isoformat(),1)]
    def pdf(self,e,validators):
        self.pdf_calls+=1
        if self.pdf_code==304:assert validators=={"If-None-Match":"doc-1"}
        return self.pdf_code,{"ETag":"doc-1"},BODY
    def api(self,k,args):
        self.api_calls.append(k)
        if k=="Auth": return {"token":"test-only"}
        if k=="JList":return [{"date":self.day,"list":self.ids}]
        return self.response
    def request(self,*args,**kw):return 200,{},json.dumps(CAT).encode()


def test_publisher_edition_reuse_and_retry_without_redownload(tmp_path):
    s=Store(tmp_path);w=MockSource()
    assert s.foi(w,NOW)["catalog_changed"]
    assert s.read_jobs(w,"foi",NOW,30)=={"changed_documents":1}
    assert not s.foi(w,NOW)["catalog_changed"] and not s.read_jobs(w,"foi",NOW,30)
    assert (w.catalogs,w.pdf_calls)==(1,1)
    w.edition="2026-11-01";s.foi(w,NOW);w.pdf_code=404
    assert s.read_jobs(w,"foi",NOW,30)=={"errors":1}
    assert len(s.jobs("foi",2))==1
    w.pdf_code=304
    assert s.read_jobs(w,"foi",NOW,30)=={"not_modified":1}
    assert s.db.execute("select error,retired from docs").fetchone()[:]==(None,0)


def test_list_receipt_withdrawal_and_seven_day_window(tmp_path):
    s=Store(tmp_path);w=MockSource();creds=s.credentials("test","local")
    w.day="2026-11-21"
    with pytest.raises(ValueError,match="seven-day"):s.judicial(w,NOW,creds)
    w.day="2026-11-22"
    assert s.judicial(w,NOW,creds,clock=lambda:NOW)["work"]=={"changed_documents":1}
    assert not s.judicial(w,NOW,creds,clock=lambda:NOW)["work"] and w.api_calls.count("JDoc")==1
    nxt=NOW.replace(day=30);w.day="2026-11-23";w.response={"error":REMOVED}
    assert s.judicial(w,nxt,creds,clock=lambda:nxt)["work"]=={"withdrawn":1}
    assert s.db.execute("select retired,sha from docs").fetchone()[:]==(1,"")


def test_empty_dated_feed_is_different_from_no_receipt(tmp_path):
    s=Store(tmp_path);w=MockSource();w.ids=[]
    assert s.judicial(w,NOW,s.credentials("a","b"),clock=lambda:NOW)["status"]=="checked"
    assert s.get("jdg_latest_list")==w.day and "JDoc" not in w.api_calls


def test_known_wrong_credentials_never_sent_to_either_api(tmp_path):
    s=Store(tmp_path);c=s.credentials("wrong-user","bad");s.put("jdg_rejected_stamp",c[2]);s.db.commit()
    w=MockSource()
    assert s.judicial(w,NOW,c)["status"]=="credentials_rejected" and not w.api_calls
    assert archive_pass(s,w,NOW,c)["status"]=="credentials_rejected"  # public catalog only
    assert s.credentials("wrong-user","changed")[2]!=c[2]
    assert Store(tmp_path).credentials("wrong-user","bad")[2]==c[2]
    assert "wrong-user" not in json.dumps(dict(s.db.execute("select key,value from meta")))


def test_only_actual_same_event_is_merged_and_new_evidence_never_silently_replaces(tmp_path):
    store=Store(tmp_path);rules=json.loads((Path(__file__).resolve().parents[1]/RULES).read_bytes())
    for e in rules["events"]:
        for d in e["documents"]:
            source,ident=d["id"].split(":",1);entry=Listing(source,ident,d["label"],d["decision_date"])
            store.queue(entry,"test")
            store.db.execute("update docs set sha=?,relevant=1 where key=?",(d["sha256"],d["id"]))
    store.db.commit()
    snap=build_snapshot(store,rules);rows=snap["rows"]
    assert len({r["case_key"] for r in rows})==snap["counts"]["events"]>=20
    case=next(r for r in rows if r["case_key"]=="e-1090025491")
    assert case["quantity"]==102 and len(case["sources"])==4
    similar=[r for r in rows if r["case_key"] in ("e-1070004633","e-1070004829")]
    assert len({r["parts"][0]["contract"] for r in similar})==2 and all(r["quantity"]==14 for r in similar)
    mixed=[r for r in rows if r["case_key"]=="e-1080003748"]
    assert sorted(r["quantity"] for r in mixed)==[3,35]
    split=next(r for r in rows if r["case_key"]=="e-1040014121")
    assert split["fill_price"] is None and split["price_detail"]=="7,215 點 × 1 口；7,214 點 × 2 口"
    assert next(r["fill_price"] for r in rows if r["case_key"]=="e-1070003278")==77
    assert write_if_changed(tmp_path/"snap.json",snap) and not write_if_changed(tmp_path/"snap.json",snap)
    store.db.execute("update docs set sha='corrected' where key=?",("judicial:"+JID,))
    assert not any(r["case_key"]=="e-1090025491" for r in build_snapshot(store,rules)["rows"])
    store.withdraw("foi:1070003278",NOW.isoformat())
    assert build_snapshot(store,rules)["counts"]["held_event_versions"]==2


def test_bulk_stream_and_deletion_are_checked_without_extracting_paths():
    assert catalog(CAT)==({"202609":(123,"20261116")},124)
    with pytest.raises(ValueError):catalog(CAT[:1])
    assert withdrawn_ids(('JID\n"'+JID+'"\n').encode())=={JID}
    with pytest.raises(ValueError):withdrawn_ids(b"changed_schema\n123\n")
    with pytest.raises(ValueError):withdrawn_ids(('note\n"also cites '+JID+'"\n').encode())
    with pytest.raises(ValueError):withdrawn_ids(('JID\n"'+JID+'00000"\n').encode())
    buf=io.BytesIO()
    with tarfile.open(fileobj=buf,mode="w") as t:
        body=json.dumps({"JID":JID,"JFULL":BODY}).encode();i=tarfile.TarInfo("../../never-written.json")
        i.size=len(body);t.addfile(i,io.BytesIO(body))
    buf.seek(0)
    assert [i for i,_ in documents(buf)]==[JID]


def test_new_uncontested_execution_then_integral_correction_and_withdrawal(tmp_path):
    s=Store(tmp_path);w=MockSource()
    # Synthetic decision with the same grammatical structure as an actual checked FOI decision.
    sample=("當事人陳述臺指選擇權爭議。四、兩造不爭執之事實:(一)114年3月5日申請人"
            "市價委託買進「TX49700PUT」25口。(二)114年3月5日上午8時46分33秒時,"
            "相對人執行「TX49700PUT」25口代為沖銷作業,沖銷結果成交價位為77點。五、本件爭點:")
    e=Listing("foi","1150123456","115年評字第000001號","2026-01-02")
    rules={"schema":1,"events":[]}
    def read(entry,body):
        s.queue(entry,"official-change")
        row=s.db.execute("select * from docs where key=?",(entry.key,)).fetchone()
        s.apply_doc(row,body,{},NOW,Counter())
    read(e,sample);r,=build_snapshot(s,rules)["rows"]
    assert r["fill_price"]==77 and r["quantity"]==25 and r["parts"][0]["strike"]==9700
    read(e,sample.replace("77點","78點"));fixed,=build_snapshot(s,rules)["rows"]
    assert fixed["case_key"]==r["case_key"] and fixed["fill_price"]==78
    read(e,sample.replace("兩造不爭執之事實","申請人主張"))
    assert not build_snapshot(s,rules)["rows"]
    read(e,sample);read(Listing("foi","1150123457",e.title,e.decision),sample)
    assert not build_snapshot(s,rules)["rows"]  # can't prove same versus different episode
    s.withdraw("foi:1150123457",NOW.isoformat())
    assert len(build_snapshot(s,rules)["rows"])==1
