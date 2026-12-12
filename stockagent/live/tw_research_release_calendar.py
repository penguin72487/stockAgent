"""Historical MOF announcements from the existing downloader, not a forecast calendar."""
from __future__ import annotations

from datetime import date, datetime, time
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
import re
from urllib.parse import urlsplit

from stockagent.data.partitioned_parquet import ParquetSource
from .tw_research_macro import _clock, _TW
from .tw_research_market_sources import _shell
from .tw_research_breadth import _registered_root
from .tw_research_provider_archive import _digest, _sig, _trusted, _Unavailable

_BASE="https://www.mof.gov.tw"
_KEY="mof_macro_release_dates"
_FIELDS=("series","period","published_on","release_url","title","index_url","index_sha256","raw_path","observed_at_utc")
_PERIOD=re.compile(r"\d{4}-(?:0[1-9]|1[0-2])")
_SHA=re.compile("[0-9a-f]{64}")


@lru_cache(maxsize=256)
def _proof(file, signature, digest, series, period_if_pdf):
    """Consume no provider quota. Parse identical immutable source bytes once."""
    from downloader.download_tw_mof_macro_release_dates import parse_listing, parse_tax_pdf_release_date
    if signature[2]>64*1024**2:raise ValueError("oversize release document")
    data=file.read_bytes()
    if sha256(data).hexdigest()!=digest or _sig(file)!=signature:
        raise ValueError("release document changed")
    if period_if_pdf:
        return parse_tax_pdf_release_date(data,period_if_pdf).isoformat()
    entries,*_=parse_listing(data,series)
    return frozenset((r["period"],r["published_on"],r["title"],r["release_url"]) for r in entries)


def _verified(market_root, item):
    series,period,pub,url,title,index,digest,raw,_=item
    if series not in {"trade","tax"} or not _PERIOD.fullmatch(str(period)) or not _SHA.fullmatch(str(digest)):
        return False
    # File path is constructed under a fixed owner; never follow the stored path,
    # which may even refer to the download worker's old mount.
    name=Path(str(raw)).name
    code=f"{int(period[:4])-1911:03d}{period[-2:]}"
    if name==f"{code}-{digest[:16]}.pdf" and series=="tax":
        if url!=index or url!=f"https://service.mof.gov.tw/public/Data/statistic/news/{code}/{code}-news.pdf":return False
        file=_trusted(market_root,f"raw/{_KEY}/tax_pdfs/{name}")
        expected=f"{int(period[:4])-1911}年{int(period[-2:])}月全國賦稅收入初步統計"
        return title==expected and _proof(file,_sig(file),digest,series,period)==pub
    if not re.fullmatch(r"page-[0-9]{3,}-"+digest[:16]+r"\.html",name):return False
    u=urlsplit(str(url));i=urlsplit(str(index))
    if u.scheme!="https" or u.netloc!="www.mof.gov.tw" or not u.path.startswith(("/singlehtml/","/download/")):return False
    if i.scheme!="https" or i.netloc!="www.mof.gov.tw" or not i.path.startswith("/multiplehtml/"):return False
    file=_trusted(market_root,f"raw/{_KEY}/{series}/{name}")
    return (period,pub,title,url) in _proof(file,_sig(file),digest,series,None)


def fiscal_calendar(repo, *, asof, start, end, now, cursor=None, limit=120, owner=False):
    if owner is not True:raise PermissionError("private research")
    end=min(end,asof)
    out=_shell("calendar")
    out.update(label="財政部實際發布",series="mof_announcements",source_label="財政部統計處｜新聞稿",
               source_url=_BASE+"/multiplehtml/384fb3077bb349ea973e7fc6f13b6974",grain="官方發布日 × 報告月份",
               note="發布日由已下載原始列表或新聞稿 PDF 核對；月份是報告期間，並非公告時間。不預測下一次發布。")
    cutoff=min(now.astimezone(_TW),datetime.combine(date.fromisoformat(asof),time.max,_TW))
    repo=Path(repo)
    try:
        from polars.exceptions import PolarsError
        from pypdf.errors import PdfReadError
        market_root=_registered_root(repo)
        path=_trusted(market_root,f"supplemental/{_KEY}.parquet")
        with ParquetSource(path) as src:
            raw=src.scan().select(*_FIELDS).collect().rows()
            key=_digest((asof,start,end,sorted((repr(r) for r in raw))))
            pos=0
            if cursor:
                f=cursor.split(".")
                if len(f)!=3 or f[:2]!=["mof",key] or not re.fullmatch(r"[0-9]{1,9}",f[2]):
                    out.update(status="source_changed",reason="restart_query_for_new_generation");return out
                pos=int(f[2])
            distinct={}
            for row in raw:
                series,period,pub,url,title,*_=row;at=_clock(row[-1])
                if not at or at>cutoff or not all(isinstance(x,str) for x in (period,pub,title,url)):continue
                try:day=date.fromisoformat(pub)
                except ValueError:continue
                if day.isoformat()!=pub or day>at.astimezone(_TW).date() or not (start or "")<=pub<=end:continue
                k=series,period,pub,url
                if k not in distinct or at<distinct[k][0]:distinct[k]=(at,row)
            rows=sorted(distinct.values(),key=lambda x:(x[1][2],x[1][0],x[1][1],x[1][3]),reverse=True)
            if pos>len(rows):raise ValueError("invalid MOF position")
            rejected=0
            for stamp,item in rows[pos:pos+limit]:
                try:ok=_verified(market_root,item)
                except (OSError,ValueError,TypeError,_Unavailable,PdfReadError):ok=False
                if not ok:rejected+=1;continue
                s,period,pub,url,title,*_=item
                out["rows"].append(dict(date=pub,label=title,publisher="財政部統計處",url=url,observed_at=stamp.isoformat(),
                                        note="統計月份："+period+" · "+("海關進出口" if s=="trade" else "全國賦稅收入")))
            out["coverage"].update(page_start=min((r["date"] for r in out["rows"]),default=None),
                page_end=max((r["date"] for r in out["rows"]),default=None),basis="限已由原下載器取得且能對回公告的資料。",
                rejected_on_page=rejected)
            if pos+limit<len(rows):out["next_cursor"]=f"mof.{key}.{pos+limit}"
            out["status"]="partial" if rejected else "verified" if out["rows"] else "not_observed"
            if rejected:out["reason"]="release_origin_unverified"
    except (OSError,ValueError,_Unavailable,PolarsError):
        out.update(status="unavailable",reason="source_missing_or_unverified",rows=[],next_cursor=None)
    return out
