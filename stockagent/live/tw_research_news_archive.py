"""Read a verified news generation without indexing bodies or treating metadata as publication.

The producer already computed exact, whole-corpus clock and coverage statistics.
For headline inspection, advance a fenced physical cursor through native row groups;
page range, source dates and availability clocks remain independent.
"""
from __future__ import annotations

from datetime import date, datetime, time
from pathlib import Path
import re

import pyarrow.parquet as pq

from .tw_research_archive import _matches_receipt, _witness
from .tw_research_macro import _clock, _TW
from .tw_research_market_sources import _shell
from .tw_research_provider_archive import _digest, _doc, _news, _result, _sig, _trusted, _Unavailable

_KEEP=("title","provider","text_kind","published_at_utc","publication_date","publication_clock_status","observed_at_utc","available_at_utc")
_CLOCKS={"source_timezone_aware":"原來源含時區的發布時刻","date_only":"僅有來源日期","invalid":"原時刻無效",
         "missing":"缺原發布時刻","naive_timezone_unverified":"時區未核實","metadata_date_not_verified_publication":"來源中繼資料日期，非發布日證明"}
_KINDS={"fulltext":"有內文的文章列（只展示標題）","headline":"僅標題的文章列"}
_UINT=re.compile(r"0|[1-9][0-9]{0,9}")


def _quality(v, total):
    q=v.get("quality",{});p=q.get("profile",{});kinds=p.get("text_kinds",[]);clocks=p.get("publication_clocks",[])
    def count(x):
        if type(x) is not int or x<0:raise ValueError("invalid archive count")
        return x
    if q.get("state")!="verified" or q.get("checks",{}).get("article_rows")!=total or sum(count(k["articles"]) for k in kinds)!=total:
        raise ValueError("unbound archive profile")
    types={k["text_kind"]:k for k in kinds}
    if set(types)-set(_KINDS) or len(types)!=len(kinds) or any(c.get("text_kind") not in types for c in clocks):
        raise ValueError("archive profile has unknown axes")
    for kind,k in types.items():
        if sum(count(c["articles"]) for c in clocks if c["text_kind"]==kind)!=k["articles"]:
            raise ValueError("unreconciled archive clocks")
    return {"articles":total,"verified_at":v["verified_at_utc"],"kinds":[
        {"label":_KINDS[k["text_kind"]],"rows":k["articles"],"missing_title":count(k["missing_title"]),
         "first":k.get("earliest_source_date"),"last":k.get("latest_source_date")} for k in kinds],
        "clocks":[{"kind":c["text_kind"],"label":_CLOCKS.get(c["publication_clock_status"],"來源未分類時制"),
                   "rows":c["articles"]} for c in clocks]}


def _physical(root, proof):
    rel,sha,n,size=proof
    path=_result(root,Path("data_news"),rel,sha,n,size)["source_path"]
    witness=_witness(path)
    if not _matches_receipt(path,witness,sha):raise _Unavailable("receipt_mismatch")
    return path,witness,n


def _record(row, cutoff, start, end, undated):
    name,provider,kind,published,day,status,observed,available=row
    if not all(isinstance(t,datetime) and t.utcoffset() is not None and t<=cutoff for t in (observed,available)):return None
    if (day is None)!=undated or day is not None and (type(day) is not date or not start<=day<=end):return None
    exact=status=="source_timezone_aware" and isinstance(published,datetime) and published.utcoffset() is not None
    if exact and published>cutoff:return None
    stamp=published.astimezone(_TW).isoformat(timespec="seconds") if exact else None
    return dict(date=day.isoformat() if day else None,source_time=stamp,label=(name.strip()[:320] if isinstance(name,str) else "") or "原表沒有標題",
                publisher=provider[:100] if isinstance(provider,str) else None,note=_CLOCKS.get(status,"原時制未核實")+
                " · "+_KINDS.get(kind,"來源未分類"),observed_at=observed.isoformat())


def _member_page(file,pos,n,remaining,*,start,end,cutoff,undated):
    """Full date statistics can prune a group only when every dated row is outside the requested interval."""
    groups=file.metadata;dtype=file.schema_arrow.get_field_index("publication_date")
    if groups.num_rows!=n or not all(k in file.schema_arrow.names for k in _KEEP):raise _Unavailable("receipt_mismatch")
    hits=[];base=0;examined=0
    for g in range(groups.num_row_groups):
        group=groups.row_group(g);finish=base+group.num_rows
        if pos>=finish:base=finish;continue
        # Use physical leaf names, not the top-level schema ordinal (nested siblings may have multiple leaves).
        col=next((group.column(j) for j in range(group.num_columns) if group.column(j).path_in_schema=="publication_date"),None)
        stats=col.statistics if dtype>=0 and col is not None else None
        no_wanted=stats and ((undated and stats.has_null_count and stats.null_count==0)
                             or (not undated and stats.has_null_count and stats.null_count==group.num_rows)
                             or (not undated and stats.has_min_max and (stats.min>end or stats.max<start)))
        if no_wanted:pos=finish;base=finish;continue
        ix=base
        for batch in file.iter_batches(row_groups=[g],batch_size=512,columns=list(_KEEP),use_threads=False):
            end_ix=ix+batch.num_rows
            if pos>=end_ix:ix=end_ix;continue
            skip=max(0,pos-ix);b=batch.slice(skip);ix+=skip
            for values in zip(*(b.column(b.schema.get_field_index(name)).to_pylist() for name in _KEEP),strict=True):
                ix+=1;pos=ix;examined+=1
                hit=_record(values,cutoff,start,end,undated)
                if hit:hits.append(hit)
                if len(hits)==remaining or examined>=8192:return hits,pos
        base=finish
    return hits,n


def build_archive_news(repo,*,asof,start,end,now,series,cursor=None,limit=120,owner=False):
    if owner is not True:raise PermissionError("private research")
    undated=series=="archive_undated"
    if series not in {"archive_headlines","archive_undated"} or not 1<=limit<=120:raise ValueError("invalid archive selection")
    repo=Path(repo);out=_shell("news");lo=date.fromisoformat(start) if start else date.min
    hi=date.fromisoformat(min(end,asof));cutoff=min(now.astimezone(_TW),datetime.combine(date.fromisoformat(asof),time.max,_TW))
    out.update(series=series,source_label="本機多來源新聞封存",source_url=None,grain="原始文章列",note=(
        "無來源日期的文章另列；起訖日不適用。只列在觀察時點已取得的標題，不顯示內文。" if undated else
        "按封存分區、原始列序瀏覽，不是全網即時排行。日期標籤不等於可證實發布時刻；只列已取得標題，不顯示內文。"))
    try:
        trusted=_trusted(repo,"data_news/verification.json");vstamp=_sig(trusted)
        generation,tables=_news(repo);proofs=tables["articles"];v=_doc(repo,"data_news/verification.json",1024**2)
        verified_at=_clock(v.get("verified_at_utc"));total=sum(p[2] for p in proofs)
        if not verified_at or v.get("manifest_content_sha256")!=generation:raise _Unavailable("receipt_mismatch")
        if cutoff<verified_at:
            out.update(reason="archive_not_yet_verified_at_cutoff");return out
        # Pin the vintage, period, lane and transaction. Future receipt clocks in
        # an immutable generation are not evidence available at its verification.
        cut=min(cutoff,verified_at);key=_digest((generation,asof,start,end,series));slot=pos=0
        if cursor:
            args=cursor.split(".")
            if len(args)!=4 or args[:2]!=["news",key] or not all(_UINT.fullmatch(x) for x in args[2:]):
                out.update(status="source_changed",reason="restart_query_for_new_generation");return out
            slot,pos=map(int,args[2:])
        if slot>=len(proofs) and (slot or pos):raise ValueError("invalid archive cursor")
        out["archive_summary"]=_quality(v,total);out["archive_summary"]["parts"]=len(proofs)
        attempts=0;start_slot=slot
        while slot<len(proofs) and len(out["rows"])<limit and attempts<8:
            path,sig,n=_physical(repo,proofs[len(proofs)-1-slot])
            if pos>n:raise ValueError("invalid archive cursor")
            with pq.ParquetFile(path) as file:
                rows,next_pos=_member_page(file,pos,n,limit-len(out["rows"]),start=lo,end=hi,cutoff=cut,undated=undated)
            if _witness(path)!=sig:raise _Unavailable("source_changed")
            out["rows"].extend(rows);attempts+=1;pos=next_pos
            if pos>=n:slot+=1;pos=0
            else:break
        if _sig(trusted)!=vstamp or _news(repo)[0]!=generation:raise _Unavailable("source_changed")
        if slot<len(proofs):out["next_cursor"]=f"news.{key}.{slot}.{pos}"
        out["status"]="verified" if out["rows"] else "search_continues" if out["next_cursor"] else "not_observed"
        out["coverage"].update(basis=f"全庫概覽固定於封存驗收日；本批從第 {min(start_slot+1,len(proofs))} 個分區讀至第 {min(slot+1,len(proofs))} 個，共 {len(proofs)} 個分區。")
    except (ValueError,OSError,KeyError,TypeError,_Unavailable) as exc:
        out.pop("archive_summary",None);out.update(status=exc.status if isinstance(exc,_Unavailable) else "unavailable",
            reason="archive_source_unverified",rows=[],next_cursor=None)
    return out
