from datetime import date, datetime, timezone
from hashlib import sha256
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_news_archive as archive

AT=datetime(2026,10,12,4,tzinfo=timezone.utc)
NOW=datetime(2026,11,26,1,tzinfo=timezone.utc)


def fixture(repo):
    root=repo/"data_news";gen="versions/20261016T123456Z-abcdef12";path=root/gen/"articles"/"part-000000.parquet";path.parent.mkdir(parents=True)
    def row(n,d,status,at=None):
        return dict(provider="publication",body="NEVER_EMIT_BODY",url="https://example.test/private?token=secret",
                    observed_at_utc=AT,available_at_utc=AT,publication_date=d,publication_clock_status=status,
                    title=f"標題 {n}",published_at_utc=at,text_kind="headline" if n%2 else "fulltext")
    d=date(2020,6,1);current=date(2026,10,12)
    rows=[row(0,current,"source_timezone_aware",AT),row(1,d,"metadata_date_not_verified_publication"),
          row(2,None,"missing"),row(3,None,"metadata_date_not_verified_publication")]
    pq.write_table(pa.Table.from_pylist(rows),path,row_group_size=2)
    counts=dict(articles=4,article_stocks=0,documents=0,metadata_observations=0)
    part=dict(path=path.relative_to(root).as_posix(),table_name="articles",sha256=sha256(path.read_bytes()).hexdigest(),rows=4,bytes=path.stat().st_size)
    m=dict(generation=gen,contract_version=2,state="ready",parts=[part],row_counts=counts)
    v=dict(state="verified",generation=gen,verified_at_utc="2026-10-16T12:34:56+00:00",parts_verified=1,
           bytes_verified=part["bytes"],row_counts=counts,manifest_content_sha256=sha256(json.dumps(m,sort_keys=True).encode()).hexdigest(),
           quality=dict(state="verified",checks=dict(article_rows=4),profile=dict(
               text_kinds=[dict(text_kind=k,articles=2,missing_title=0,earliest_source_date="2020-06-01",latest_source_date="2026-10-12") for k in ["headline","fulltext"]],
               publication_clocks=[dict(text_kind="fulltext",articles=1,publication_clock_status=s) for s in ["source_timezone_aware","missing"]]+[
                   dict(text_kind="headline",articles=2,publication_clock_status="metadata_date_not_verified_publication")])))
    for name,body in [("manifest",m),("verification",v)]:(root/(name+".json")).write_text(json.dumps(body))
    return path


def get(root,**kw):
    return archive.build_archive_news(root,**(dict(asof="2026-11-26",start=None,end="2026-11-25",now=NOW,limit=1,owner=True,series="archive_headlines")|kw))


def test_receipt_bound_whole_library_is_not_a_page_or_publication_time(tmp_path):
    fixture(tmp_path);a=get(tmp_path);assert a["archive_summary"]["articles"]==4 and a["status"]=="verified" and len(a["rows"])==1
    assert a["rows"][0]["source_time"].endswith("+08:00")
    b=get(tmp_path,cursor=a["next_cursor"]);r,=b["rows"]
    assert r["label"]=="標題 1" and r["source_time"] is None and "非發布日證明" in r["note"]
    assert not any(x in str((a,b)) for x in ("NEVER_EMIT_BODY","?token=",".parquet"))
    assert get(tmp_path,cursor=a["next_cursor"],start="2020-01-01")["status"]=="source_changed"
    assert get(tmp_path,asof="2026-10-15")["reason"]=="archive_not_yet_verified_at_cutoff"


def test_null_dates_source_order_and_historical_filter(tmp_path):
    fixture(tmp_path);a=get(tmp_path,series="archive_undated",limit=12)
    assert [r["label"] for r in a["rows"]]==["標題 2","標題 3"] and not a["next_cursor"]
    assert all(r["date"] is None for r in a["rows"])
    old=get(tmp_path,start="2020-01-01",end="2020-12-31",limit=12)
    assert [r["label"] for r in old["rows"]]==["標題 1"]


def test_changed_source_fails_closed_and_other_lanes_never_open_files(tmp_path):
    with pytest.raises(PermissionError):get(tmp_path,owner=False)
    path=fixture(tmp_path);assert get(tmp_path)["rows"]
    raw=path.read_bytes();path.write_bytes(raw[:40]+bytes([raw[40]^1])+raw[41:])
    x=get(tmp_path);assert x["status"]=="receipt_mismatch" and not x["rows"] and "archive_summary" not in x
