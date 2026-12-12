from datetime import datetime
from hashlib import sha256
from zoneinfo import ZoneInfo
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live.tw_research_release_calendar import fiscal_calendar

NOW=datetime(2026,11,26,1,tzinfo=ZoneInfo("Asia/Taipei"))
BASE="https://www.mof.gov.tw"
INDEX=BASE+"/multiplehtml/384fb3077bb349ea973e7fc6f13b6974"
def build(tmp, *, periods=(9,10)):
    root=tmp/"data_tw_public";raw=root/"raw"/"mof_macro_release_dates"/"trade";raw.mkdir(parents=True)
    rows=[];body=[]
    for m in periods:
        p=f"2026-{m:02d}";t=f"115年{m}月海關進出口貿易初步統計";d=f"2026-{m+1:02d}-09"
        h=f"/singlehtml/research?cntId={m}";u=BASE+h
        body.append(f'<tr><td data-title="標題："><a href="{h}">{t}</a></td><td data-title="發布日期：">{d}</td></tr>')
        rows.append(dict(series="trade",period=p,published_on=d,release_url=u,title=t,index_url=INDEX))
    html=('<meta charset="utf-8"><div class="application"><table class="table-list"><thead><tr><th>序號</th><th>標題</th><th>發布日期</th></tr></thead><tbody>'
          +''.join(body)+'</tbody></table></div><div id="pages"><p>總共1頁，2筆資料</p></div>').encode()
    digest=sha256(html).hexdigest();f=raw/f"page-001-{digest[:16]}.html";f.write_bytes(html)
    path=root/"supplemental"/"mof_macro_release_dates.parquet";path.parent.mkdir()
    for row in rows:row.update(index_sha256=digest,raw_path="/old/mount/"+f.name,observed_at_utc="2026-11-12T12:00:00Z")
    pq.write_table(pa.Table.from_pylist(rows),path);return f,path,rows

def run(tmp,**kwargs):
    return fiscal_calendar(tmp,**(dict(asof="2026-11-26",start=None,end="2026-11-25",now=NOW,owner=True)|kwargs))

def test_native_announcement_not_statistic_period_or_receipt_time(tmp_path):
    build(tmp_path);x=run(tmp_path,limit=1)
    assert x["status"]=="verified" and x["rows"][0]["date"]=="2026-11-09" and "2026-10" in x["rows"][0]["note"]
    assert run(tmp_path,limit=1,cursor=x["next_cursor"])["rows"][0]["date"]=="2026-10-09"
    assert not run(tmp_path,asof="2026-11-10",end="2026-11-10")["rows"]
    assert run(tmp_path,start="2026-11-01",cursor=x["next_cursor"])["status"]=="source_changed"

def test_forged_event_or_changed_raw_cannot_be_displayed(tmp_path):
    f,p,rows=build(tmp_path);rows[-1]["published_on"]="2026-11-10"
    pq.write_table(pa.Table.from_pylist(rows),p);x=run(tmp_path)
    assert x["status"]=="partial" and len(x["rows"])==1 and x["coverage"]["rejected_on_page"]==1
    f.write_bytes(b"not the same file");assert run(tmp_path)["rows"]==[]

def test_no_owner_or_redirected_authority(tmp_path):
    with pytest.raises(PermissionError):run(tmp_path,owner=False)
    raw,p,rows=build(tmp_path);other=tmp_path/"elsewhere";raw.rename(other);raw.symlink_to(other)
    assert not run(tmp_path)["rows"]
