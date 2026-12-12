"""Read-only individual-security history. Source dates are not publication dates.

Never import the provider SDK, request a download, query the simulation ledger,
or infer a historical stock-futures relation from the latest catalog.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from contextlib import contextmanager
from functools import lru_cache
import gzip
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sqlite3
from zoneinfo import ZoneInfo

import polars as pl

from stockagent.data.finlab_acquisition_contract import read_receipt_bound_source, safe_stem
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data.tw_stock_futures_catalog import (MAX_CATALOG_BYTES, load_stock_futures_catalog,
                                                     parse_stock_futures_catalog, rows_digest)

_TZ = ZoneInfo("Asia/Taipei")
_SHA = re.compile(r"[a-f0-9]{64}")
_SYM = re.compile(r"[0-9]{4,6}[A-Z]?")
_CURSOR = re.compile(r"([a-f0-9]{24})\.([0-9]{4}-[0-9]{2}-[0-9]{2})\.([0-9]{1,7})\.([0-9]{12,17})")
_FLOOR = date(1900, 1, 1)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_TDCC = {
    "data_gov_tdcc_shareholding_distribution": ("data.gov.tw", "https://opendata.tdcc.com.tw/getOD.ashx?id=1-5"),
    "tdcc_shareholding_distribution": ("TDCC OpenAPI", "https://openapi-t.tdcc.com.tw/v1/opendata/1-5"),
}
_FUT = "taifex_daily_futures"
_FUT_URL = "https://openapi.taifex.com.tw/v1/DailyMarketReportFut"
_MARGIN = {"single_stock_futures_margining":"/SingleStockFuturesMargining",
           "single_stock_futures_e_t_f_margining":"/SingleStockFuturesETFMargining"}
_FIN = {
    "branches": (("broker_transactions", None),),
    "etf_nav": (("tw_etf_nav_daily:折溢價(%)", "premium_pct"), ("tw_etf_nav_daily:淨值", "nav")),
    "governance": (("chairman_ceo_duality:董事長是否兼任總經理", "chair_ceo"),
                   ("board_election_methods:當選人數", "elected_count"),("board_election_methods:候選人人數","candidate_count"),
                   ("board_election_methods:是否選任董監事","elects_directors"),
                   ("board_election_methods:是否採候選人提名制選任董監事","nomination_system"),
                   ("board_election_methods:董監事選任方式","election_method"),
                   ("board_election_methods:股東會類別","meeting_type"),("board_election_methods:股東會日期","meeting_date")),
    "finlab_history": (("etl:inventory:大於四百張佔比","large_pct"),("etl:inventory:大於四百張股數","large_shares"),
                       ("etl:inventory:大於四百張人數","large_holders"),("etl:inventory:全部人數","total_holders")),
}
_FM="TaiwanStockHoldingSharesPer"
_HOLDER_SERIES={"tdcc_official":("集保結算所・官方留存","public","https://data.gov.tw/dataset/11452"),
    "finlab_history":("FinLab・大於四百張與全部人數（私人歷史）","owner_only","https://finlab.finance/data/"),
    "finmind_history":("FinMind・逐級股權分散（私人歷史）","owner_only","https://finmind.github.io/tutor/TaiwanMarket/Chip/")}
_LARGE_FM=("400,001-600,000","600,001-800,000","800,001-1,000,000","more than 1,000,001")
_COLUMNS = {
    "holders": (("large_pct","持有 400,001 股以上占比","%","number"),
                ("large_holders","上述級距人數","人","number"),("large_shares","上述級距股數","股","number"),
                ("total_holders","原表合計人數","人","number")),
    "branches": (("broker_id","分點代碼","","text"),("broker","券商分點","","text"),
                 ("buy","買進（來源原值）","單位未核實","number"),("sell","賣出（來源原值）","單位未核實","number"),
                 ("net","買進減賣出（同來源）","單位未核實","number"),("key_date","來源 key_date","","date")),
    "etf_nav": (("premium_pct","折溢價","%","number"),("nav","每單位淨值","原幣／單位","number")),
    "governance": (("chair_ceo","董事長是否兼任總經理","","text"),("elected_count","董監改選資料：當選人數","人","number"),
                   ("candidate_count","候選人人數","人","number"),("elects_directors","是否選任董監事","","text"),
                   ("nomination_system","是否採候選人提名制","","text"),("election_method","選任方式","","text"),
                   ("meeting_type","股東會類別","","text"),("meeting_date","原表股東會日期","","date")),
    "futures_oi": (("product","期貨商品","","text"),("contract_month","到期月份","","text"),
                   ("open_interest","日盤未沖銷契約數","口","number")),
}
_ORIGINS = {
    "holders": ("集保結算所・集保戶股權分散表","https://data.gov.tw/dataset/11452"),
    "branches": ("FinLab・券商分點買賣超","https://finlab.finance/data/broker-branch-flow"),
    "etf_nav": ("FinLab・ETF 折溢價與淨值","https://finlab.finance/data/etf-nav-discount-premium"),
    "governance": ("FinLab・董事長兼任與董監選任資料","https://finlab.finance/data/"),
    "futures_oi": ("期交所・個股期貨標的名單 × 期貨每日交易行情","https://data.gov.tw/dataset/11319"),
}
_NOTE = {
    "holders":"12–15 級合計；16 調整、17 合計均不納入。缺任何必要級距不補零。",
    "branches":"下載器實際收錄的分點列，不宣稱涵蓋所有券商成交。買賣單位未核實，不換算股、張或金額。",
    "etf_nav":"以研究時已取得的版本查看來源日期，不代表當時已發布；淨值不推測幣別。",
    "governance":"來源索引是觀測日期，不是股東會／改選發生日。未取得的欄位不是零或否。",
    "futures_oi":"只接可核實同一交易日的個股標的對照。各商品、原始月份與一般交易時段分列，不累加夜盤或價差契約。",
}


def _digest(value):
    return sha256(json.dumps(value,sort_keys=True,ensure_ascii=False,default=str,separators=(",",":")).encode()).hexdigest()


def _date(raw):
    if isinstance(raw,datetime):
        return raw.date()
    if isinstance(raw,date):
        return raw
    s=str(raw or "").strip()
    try:
        if re.fullmatch(r"[0-9]{8}",s):
            return datetime.strptime(s,"%Y%m%d").date()
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:[ T]00:00:00(?:\.0{1,9})?)?",s):
            return date.fromisoformat(s[:10])
    except ValueError:
        pass
    return None


def _instant(raw):
    try:
        stamp=datetime.fromisoformat(str(raw or "").replace("Z","+00:00"))
        return stamp.astimezone(timezone.utc) if stamp.utcoffset() is not None else None
    except (ValueError,OverflowError):
        return None


def _num(raw, *, integral=False):
    if raw is None or type(raw) is bool:
        return None
    try:
        val=float(str(raw).strip().replace(",",""))
        if not math.isfinite(val) or integral and (not val.is_integer() or abs(val)>2**53-1):
            return None
        return int(val) if integral else val
    except (ValueError,OverflowError):
        return None


def _text(raw):
    return raw.strip() if isinstance(raw,str) and 0<len(raw.strip())<=160 and not any(ord(c)<32 or c in "<>" for c in raw) else None


def _identity(path):
    st=path.stat()
    return (str(path),st.st_dev,st.st_ino,st.st_ctime_ns,st.st_mtime_ns,st.st_size)


def _market_clock(row, dataset, origin, url, day, cutoff):
    captured=_instant(row.get("_downloaded_at_utc"))
    asof=_date(row.get("_as_of_date"))
    raw_sha=row.get("_payload_sha256")
    if (not day or not captured or captured>cutoff or not asof or not day<=asof<=captured.astimezone(_TZ).date()
            or _date(row.get("date"))!=asof or row.get("_dataset")!=dataset or row.get("_source")!=origin
            or row.get("_url")!=url or raw_sha and not _SHA.fullmatch(str(raw_sha))):
        return None
    return captured.isoformat()


def _add(book,key,clock,value):
    """Latest capture per *native* key; equal-clock conflicting observations stay unknown."""
    old=book.get(key)
    if old is None or clock>old[0]:
        book[key]=(clock,value)
    elif clock==old[0] and old[1]!=value:
        book[key]=(clock,None)


def _scan(snapshot):
    # ParquetSource verifies all members, including ones pruned by the decoder.
    if not snapshot.members:
        return snapshot.scan()
    return pl.scan_parquet([str(p) for p in snapshot.members],glob=False,hive_partitioning=False,parallel="prefiltered")


def _native_span(col,lo,hi):
    # Exact compact basic ISO source date; no inference from a capture partition.
    return pl.col(col).is_between(pl.lit(lo.strftime("%Y%m%d")),pl.lit(hi.strftime("%Y%m%d")))


def _capture_cols(s):
    required={"date","_as_of_date","_url","_source","_dataset","_downloaded_at_utc"}
    if not required<=set(s.schema.names):
        raise ValueError("unknown native capture schema")
    return sorted(required | ({"_payload_sha256"}&set(s.schema.names)))


_ERRORS=(OSError,KeyError,TypeError,ValueError,RuntimeError,ImportError,sqlite3.Error,pl.exceptions.PolarsError)


def _holders(repo,symbol,lo,hi,cutoff):
    receipts=[]; issues=[]; sources={}
    for dataset,(origin,url) in _TDCC.items():
        try:
            with ParquetSource(repo/"data_tw_public"/(dataset+".parquet")) as s:
                receipts.append((dataset,_identity(s.path)))
                cols=set(s.schema.names); event=next(c for c in ("資料日期","\ufeff資料日期") if c in cols)
                data_cols=[event,"持股分級","人數","股數","占集保庫存數比例%"]
                meta=["_data_gov_id","_resource"] if origin=="data.gov.tw" else []
                frame=(_scan(s).filter((pl.col("證券代號").str.strip_chars()==pl.lit(symbol)) & _native_span(event,lo,hi))
                    .select(*data_cols,*_capture_cols(s),*meta).collect())
            book={}
            for r in frame.iter_rows(named=True):
                d=_date(r[event]); stamp=_market_clock(r,dataset,origin,url,d,cutoff)
                if not stamp or (meta and (str(r.get("_data_gov_id"))!="11452" or r.get("_resource")!="resource_0")):
                    issues.append("unverified_holder_receipt"); continue
                level=_num(r["持股分級"],integral=True)
                if level not in range(1,18):
                    issues.append("unknown_holder_tier"); continue
                vals=(_num(r["人數"],integral=True),_num(r["股數"],integral=True),_num(r["占集保庫存數比例%"]))
                if level!=16 and any(v is not None and v<0 for v in vals) or vals[2] is not None and vals[2]>100:
                    vals=None
                _add(book,(d.isoformat(),level),stamp,vals)
            for key,(at,value) in book.items():
                sources.setdefault(key,[]).append((at,value))
        except (*_ERRORS,StopIteration):
            receipts.append((dataset,None)); issues.append("source_missing_or_unverified:"+dataset)
    grouped={}
    for (day,level),observed in sources.items():
        values={v for _,v in observed}
        value=next(iter(values)) if len(values)==1 else None
        if value is None:
            issues.append("conflicting_holder_tier")
        grouped.setdefault(day,{})[level]={"level":level,"people":value[0] if value else None,"shares":value[1] if value else None,
            "pct":value[2] if value else None,"observed_at":max(at for at,_ in observed)}
    rows=[]
    for day,tiers in grouped.items():
        large=[tiers.get(i,{}) for i in range(12,16)]
        def precise(k):
            vals=[x.get(k) for x in large]
            return round(sum(vals),10) if all(v is not None for v in vals) else None
        pct=precise("pct")
        if pct is None or pct>100.02:
            issues.append("large_holder_tier_missing_or_inconsistent"); pct=None
        rows.append({"date":day,"large_pct":pct,"large_holders":precise("people"),"large_shares":precise("shares"),
                     "total_holders":tiers.get(17,{}).get("people"),"tiers":[tiers[k] for k in sorted(tiers)]})
    return rows,receipts,issues,{}


@lru_cache(maxsize=6)
def _bound_fin(root,key,generation):
    """Keep the already verified *same immutable* generation; never cache entitlement or outage."""
    head=root/"receipts"/(safe_stem(key)+".json")
    path,receipt=read_receipt_bound_source(root,key,head)
    if _identity(head)!=generation:
        raise ValueError("FinLab receipt changed during capture")
    return ParquetSource(path),receipt


@contextmanager
def _fin(root,key,cutoff):
    root=root.resolve(); head=root/"receipts"/(safe_stem(key)+".json"); generation=_identity(head)
    snap,receipt=_bound_fin(root,key,generation)
    observed=_instant(receipt.get("acquisition_completed_at_utc") or receipt.get("fetched_at_utc"))
    if (not observed or observed>cutoff or receipt.get("status")!="downloaded_unverified_for_pit"
            or receipt.get("redistribution")!="local_only_not_published" or receipt.get("publication_time_status")!="not_verified"):
        raise ValueError("unverified private source receipt")
    snap.verify()
    with snap:
        yield snap,receipt,observed.isoformat()
    if _identity(head)!=generation:
        raise ValueError("FinLab receipt changed during projection")


def _wide(repo,symbol,lo,hi,cutoff,category):
    meta=[]; issues=[]; merged={}
    for key,col in _FIN[category]:
        try:
            with _fin(repo/"data_finlab",key,cutoff) as (s,r,at):
                meta.append((key,r["sha256"],at))
                if symbol not in s.schema.names:
                    issues.append("symbol_not_in_source:"+col); continue
                # Wide tables are small after column projection. Parse native
                # labels, never infer them by row order or the receipt date.
                table=s.read(columns=["source_index",symbol])
                if table.num_rows>200000:
                    raise ValueError("unexpected wide reporting grain")
                book={}
                for label,value in zip(table["source_index"].to_pylist(),table[symbol].to_pylist(),strict=True):
                    d=_date(label)
                    if not d:
                        issues.append("unverified_observation_date"); continue
                    if not lo<=d<=hi or d>cutoff.astimezone(_TZ).date():
                        continue
                    if col=="meeting_date":
                        native_date=_date(value); val=native_date.isoformat() if native_date else None
                    elif col in {"chair_ceo","elects_directors","nomination_system","election_method","meeting_type"}:
                        val=_text(value)
                    else:
                        val=_num(value,integral=col in {"elected_count","candidate_count","large_holders","large_shares","total_holders"})
                        if category=="finlab_history" and val is not None and (val<0 or col=="large_pct" and val>100):
                            issues.append("holder_value_out_of_range");val=None
                    if val is None:
                        continue
                    _add(book,d.isoformat(),at,val)
                for day,(_,value) in book.items():
                    if value is None:
                        issues.append("conflicting_observations:"+col)
                    row=merged.setdefault(day,{"date":day,"observed_at_by_field":{}})
                    row[col]=value; row["observed_at_by_field"][col]=at
        except _ERRORS:
            meta.append((key,None)); issues.append("source_missing_or_unverified:"+col)
    fields=[c for _,c in _FIN[category]]
    for row in merged.values():
        row["missing_fields"]=[k for k in fields if row.get(k) is None]
        for k in fields: row.setdefault(k,None)
    return list(merged.values()),meta,issues,{"missingness":"per_row_missing_fields_no_forward_fill"}


@lru_cache(maxsize=48)
def _mind_snapshot(root,partition,head_generation):
    """Exact sponsor task, immutable receipt and complete native member proofs."""
    from downloader.parquet_integrity import parquet_receipt_error
    folder=Path("receipts")/_FM/"all"
    head=root/folder/(partition+".json")
    if head.is_symlink() or head.stat().st_size>2*1024**2: raise ValueError("invalid FinMind receipt path")
    item=json.loads(head.read_bytes()); relative=Path(str(item.get("parquet_path","")))
    if (item.get("dataset")!=_FM or item.get("data_id")!="" or item.get("partition")!=partition
            or item.get("kind")!="day" or item.get("status")!="complete" or item.get("historical_point_in_time") is not False
            or item.get("source_first_date")!=partition or item.get("source_last_date")!=partition
            or not relative.is_relative_to(Path("parquet")/_FM/"all"/partition) or ".." in relative.parts
            or not (root/relative).resolve().is_relative_to(root/"parquet"/_FM) or parquet_receipt_error(root,item)):
        raise ValueError("FinMind receipt does not prove source")
    snap=ParquetSource(root/relative)
    if _identity(head)!=head_generation or snap.rows!=item["rows"]: raise ValueError("FinMind source changed")
    return snap,item


def _finmind_holders(repo,symbol,lo,hi,page_hi,cutoff):
    root=(repo/"data_finmind/sponsor").resolve()
    db=sqlite3.connect((root/"queue.sqlite3").as_uri()+"?mode=ro",uri=True,timeout=0.4)
    try:
        db.execute("PRAGMA query_only=ON")
        # Only this source/period range, not unrelated scheduler churn. Empty
        # responses and pending tasks are not observations or zero positions.
        tasks=db.execute("SELECT partition,receipt_path,rows FROM tasks WHERE dataset=? AND data_id='' "
            "AND partition BETWEEN ? AND ? AND state='complete' ORDER BY partition DESC",(_FM,lo.isoformat(),hi.isoformat())).fetchall()
    finally:
        db.close()
    heads=[]; stamps=[];issues=[]
    for partition,relative,nrows in tasks:
        d=_date(partition); target=Path("receipts")/_FM/"all"/(str(partition)+".json")
        try:
            if d is None or d.isoformat()!=partition or str(target)!=relative or type(nrows)!=int or nrows<=0:
                raise ValueError("unexpected FinMind task identity")
            sig=_identity(root/target);stamps.append((partition,nrows,sig))
            if d<=page_hi:heads.append((partition,nrows,sig))
        except _ERRORS:
            stamps.append((partition,nrows,None));issues.append("missing_finmind_task_receipt")
    # Anchor the whole query generation, but verify/decode only bounded
    # eligible report dates per page. Date jumps use the original queue.
    records=heads[:24];rows=[]
    for partition,nrows,sig in records:
        try:
            snap,item=_mind_snapshot(root,partition,sig);reported=_instant(item.get("fetched_at_utc"))
            if reported is None or reported>cutoff or reported.astimezone(_TZ).date()<_date(partition) or item["rows"]!=nrows:
                raise ValueError("unknown or future FinMind capture")
            snap.verify()
            with snap:
                data=(_scan(snap).filter(pl.col("stock_id")==pl.lit(symbol))
                      .select("date","HoldingSharesLevel","people","percent","unit").collect())
            if _identity(root/"receipts"/_FM/"all"/(partition+".json"))!=sig:
                raise ValueError("FinMind receipt changed during projection")
            if not data.height: continue
            tiers={}; clipped=False
            for row in data.iter_rows(named=True):
                if _date(row["date"])!=_date(partition): raise ValueError("wrong FinMind report day")
                level=_text(row["HoldingSharesLevel"])
                if not level:raise ValueError("unknown FinMind tier")
                people,pct,amount=_num(row["people"],integral=True),_num(row["percent"]),_num(row["unit"],integral=True)
                value=(people,pct,amount)
                if level in tiers and tiers[level]!=value:raise ValueError("conflicting FinMind tier")
                tiers[level]=value
            large=[tiers.get(k,(None,None,None)) for k in _LARGE_FM]
            def component(i):
                vals=[row[i] for row in large]
                if any(v is None or v<0 for v in vals):return None
                return round(sum(vals),10)
            pct=component(1);qty=component(2)
            if pct is not None and pct>100.02:pct=None
            # Several older stock observations report exactly INT32_MAX (even
            # in both the top tier AND total). Don't turn that boundary into
            # a verified quantity. Preserve original tier values for inspection.
            clipped=any(v[2]==2147483647 for v in large)
            if clipped:issues.append("possible_int32_quantity_clipping");qty=None
            if pct is None:issues.append("missing_or_invalid_large_holder_tiers")
            rows.append({"date":partition,"large_pct":pct,"large_holders":component(0),"large_units_raw":qty,
                "total_holders":tiers.get("total",(None,None,None))[0],"observed_at":reported.isoformat(),
                "possible_int32_quantity_clipping":clipped,"tiers":[{"level":lvl,"people":v[0],"pct":v[1],"unit_raw":v[2]}
                       for lvl,v in sorted(tiers.items())],"native_unit_status":item.get("volume_units",{}).get("stock_share_unit_status")})
        except _ERRORS:
            issues.append("finmind_report_missing_or_unverified")
    return rows,[("finmind_sponsor_current_tasks",_digest(stamps))],issues,{"dataset_complete_report_tasks_in_range":len(tasks),
        "page_report_tasks_examined":len(records),"first_report_in_window":records[-1][0] if records else None,
        "next_older_report":heads[len(records)][0] if len(heads)>len(records) else None,
        "coverage_basis":"verified_native_reports_only_not_security_lifetime"}


@lru_cache(maxsize=2)
def _branch_members(snap):
    """All members already proved; missing date statistics always decode, never omit."""
    parts=[]
    for path,footer in zip(snap.members,snap.member_footers,strict=True):
        bounds=[]
        for i in range(footer.num_row_groups):
            rg=footer.row_group(i)
            if not rg.num_rows: continue
            field=rg.column(footer.schema.names.index("date")); stats=field.statistics
            low,high=(_date(stats.min),_date(stats.max)) if stats and stats.has_min_max else (None,None)
            if not low or not high or low>high:
                bounds=None;break
            bounds.append((low,high))
        parts.append((str(path),bounds))
    return parts


def _branches(repo,symbol,lo,hi,cutoff):
    key="broker_transactions"
    with _fin(repo/"data_finlab",key,cutoff) as (snap,r,at):
        if r.get("event_time_column")!="date" or r.get("storage_layout")!="provider_long_arrow":
            raise ValueError("unknown native branch schema")
        first,last=_date(str(r.get("first_event_at",""))[:10]),_date(str(r.get("last_event_at",""))[:10])
        if not first or not last or last<first:
            raise ValueError("unverified branch event-time bounds")
        spec=["date","stock_id","symbol","broker","broker_id","buy","sell","key_date","source_index"]
        if not set(spec)<=set(snap.schema.names): raise ValueError("missing native branch columns")
        members=[p for p,bounds in _branch_members(snap) if bounds is None or any(a<=hi and b>=lo for a,b in bounds)]
        data=(pl.scan_parquet(members,glob=False,hive_partitioning=False,parallel="prefiltered")
              .filter((pl.col("stock_id")==pl.lit(symbol))&(pl.col("symbol")==pl.lit(symbol))
                      &(pl.col("date")>=datetime.combine(lo,time.min))&(pl.col("date")<datetime.combine(hi+timedelta(days=1),time.min)))
              .select(spec).collect()) if members else pl.DataFrame()
    rows=[]; issues=[]; seen=set()
    for item in data.iter_rows(named=True):
        index=str(item["source_index"])
        if not re.fullmatch(r"[0-9]{1,12}",index) or index in seen:
            raise ValueError("branch row identity conflict")
        seen.add(index); d=_date(item["date"]); key_date=_date(item["key_date"])
        if not d or not lo<=d<=hi: raise ValueError("invalid branch date")
        buy,sell=_num(item["buy"],integral=True),_num(item["sell"],integral=True)
        if buy is None or sell is None or buy<0 or sell<0:
            issues.append("unknown_branch_quantity"); buy=sell=None
        rows.append({"date":d.isoformat(),"broker":_text(item["broker"]),"broker_id":_text(item["broker_id"]),
            "buy":buy,"sell":sell,"net":buy-sell if buy is not None else None,"key_date":key_date.isoformat() if key_date else None,
            "source_row":int(index),"observed_at":at})
    return rows,[(key,r["sha256"],at)],issues,{"dataset_first_event":first.isoformat(),"dataset_last_event":last.isoformat()}


@lru_cache(maxsize=180)
def _margin_rows(root, slug, captured, generation):
    # Use the acquisition owner's authenticated receipt only; read neither
    # margins nor prices. Retain the original row's symbol/product/civil date.
    from scripts.download_taifex_openapi_catalog import _json_rows, _parse_structured_content, _valid_receipt
    receipt=_valid_receipt(root,captured,_MARGIN[slug])
    if not receipt or receipt.get("status")!="complete":
        raise ValueError("unverified official receipt")
    raw=root/receipt["raw_path"]; normalized=root/receipt["normalized_path"]
    with gzip.open(raw,"rb") as stream:
        body=stream.read(8*1024**2+1)
    if (len(body)>8*1024**2 or len(body)!=receipt.get("response_bytes") or sha256(body).hexdigest()!=receipt["response_sha256"]):
        raise ValueError("raw stock margin table mismatches response")
    document,fmt=_parse_structured_content(body,receipt.get("response_content_type",""))
    native=_json_rows(document)
    if fmt!=(receipt.get("response_format") or ("json" if raw.name.endswith(".json.gz") else "csv")) or len(native)!=receipt["rows"]:
        raise ValueError("unverified stock margin row count")
    fields=next((list(cols) for cols in (("Date","Contract","UnderlyingSecurityCode"),("日期","股票期貨英文代碼","股票期貨標的證券代號"))
                 if native and all(c in native[0] for c in cols)), None)
    if not fields: raise ValueError("unknown margin mapping schema")
    expected=sorted(tuple(str(row[k]).strip() for k in fields) for row in native)
    with ParquetSource(normalized) as source:
        frame=source.read(columns=[*fields,"_source_path","_content_sha256"]).to_pylist()
        if (len(frame)!=len(expected) or any(row["_source_path"]!=_MARGIN[slug] or row["_content_sha256"]!=receipt["response_sha256"] for row in frame)
                or sorted(tuple(str(row[k]).strip() for k in fields) for row in frame)!=expected):
            raise ValueError("stock margin normalized projection differs from raw")
    head=root/"receipts/openapi"/captured.isoformat()/(slug+".json")
    if generation!=(_identity(head),_identity(raw),_identity(normalized)):
        raise ValueError("stock margin capture changed during research read")
    # Bind only the date actually printed on the official schedule. A capture
    # on the following morning proves this dated relation retrospectively;
    # it does not prove membership on the capture date or the intervening days.
    return tuple((day.isoformat(),prod,stock) for d,prod,stock in expected if (day:=_date(d)) and day<=captured
                 and re.fullmatch("[A-Z0-9]{2,5}",prod) and _SYM.fullmatch(stock))


def _catalog_maps(repo,symbol,lo,hi,cutoff,proofs=None):
    root=repo/"data_tw_futures"; paths=[root/"taifex_stock_futures_catalog.json"]
    paths += sorted((root/"research").glob("official_catalog_????????_v1/taifex_stock_futures_catalog.json"))
    bindings={}; dates=set(); anchors=[]; issues=[]
    def bind(d,product,sid,at,origin):
        bindings.setdefault((d,product),set()).add(sid)
        if sid==symbol:
            dates.add(d)
            if proofs is not None and at.isoformat()<proofs.get((d,product),{}).get("observed_at","~"):
                proofs[d,product]={"source":origin,"observed_at":at.isoformat(),"source_date":d}
    for path in paths:
        try:
            if path.stat().st_size>MAX_CATALOG_BYTES: raise ValueError("oversized catalog")
            doc=json.loads(path.read_bytes()); at=_instant(doc.get("retrieved_at_utc")); sha=str(doc.get("source_sha256"))
            if not at or not _SHA.fullmatch(sha): raise ValueError("catalog clock or digest")
            if at>cutoff or not lo<=at.astimezone(_TZ).date()<=hi: continue
            cat=load_stock_futures_catalog(path,now=at)
            raw=path.parent/"stock_futures_catalog_sources"/(sha+".html")
            if cat.reason or cat.observed_at!=at.isoformat() or raw.stat().st_size>MAX_CATALOG_BYTES: raise ValueError("catalog unverified")
            html=raw.read_bytes()
            if sha256(html).hexdigest()!=sha or rows_digest(parse_stock_futures_catalog(html.decode("utf-8-sig")))!=doc["rows_sha256"]:
                raise ValueError("catalog source mismatch")
            d=at.astimezone(_TZ).date().isoformat(); anchors.append((d,sha)); dates.add(d)
            for sid,products in cat.products.items():
                for prod in products: bind(d,prod+"F",sid,at,"https://www.taifex.com.tw/cht/2/stockLists")
        except _ERRORS:
            anchors.append((path.parent.name,None)); issues.append("catalog_missing_or_unverified")
    archive=repo/"data_taifex_public_history"
    directory=archive/"receipts/openapi"
    for slug,endpoint in _MARGIN.items():
        for path in sorted(directory.glob("????-??-??/"+slug+".json")):
            cap=_date(path.parent.name)
            if not cap or cap<lo or cap>cutoff.astimezone(_TZ).date(): continue
            try:
                if path.is_symlink() or path.stat().st_size>32768: raise ValueError("unsafe receipt")
                doc=json.loads(path.read_bytes())
                digest=str(doc.get("response_sha256")); at=_instant(doc.get("captured_at_utc"))
                if not at or not _SHA.fullmatch(digest): raise ValueError("invalid dated mapping receipt")
                if at>cutoff: continue
                fmt=doc.get("response_format") or ("json" if str(doc.get("raw_path","")).endswith(".json.gz") else "csv")
                if fmt not in {"json","csv"}: raise ValueError("unknown stock margin response format")
                raw=f"raw/openapi/{slug}/{digest}.{fmt}.gz"; norm=f"shards/openapi/{slug}/{digest}.parquet"
                if (at.astimezone(_TZ).date()!=cap or doc.get("point_in_time_rule")!="not_available_before_captured_at_utc"
                       or doc.get("source_url")!="https://openapi.taifex.com.tw/v1"+endpoint
                       or doc.get("raw_path")!=raw or doc.get("normalized_path")!=norm
                       or any((archive/k).resolve()!=archive.resolve()/k for k in (raw,norm))):
                    raise ValueError("wrong stock margin receipt scope")
                generation=(_identity(path),_identity(archive/raw),_identity(archive/norm))
                for d,prod,sid in _margin_rows(archive.resolve(),slug,cap,generation):
                    if lo.isoformat()<=d<=hi.isoformat():
                        bind(d,prod,sid,at,doc["source_url"])
                anchors.append((slug,cap,digest,doc["normalized_sha256"]))
            except _ERRORS:
                anchors.append((slug,cap,None));issues.append("official_dated_mapping_unverified")
    out={d:[] for d in sorted(dates)}
    for (d,prod),sids in bindings.items():
        if symbol in sids and len(sids)==1: out[d].append(prod)
        elif symbol in sids: issues.append("conflicting_stock_product_mapping")
    return out,anchors,issues


def _futures(repo,symbol,lo,hi,cutoff):
    proofs={}
    maps,meta,issues=_catalog_maps(repo,symbol,lo,hi,cutoff,proofs)
    usable={k:v for k,v in maps.items() if lo.isoformat()<=k<=hi.isoformat() and v}
    dates=sorted(k for k in maps if lo.isoformat()<=k<=hi.isoformat())
    extras={"verified_mapping_dates":dates,"historical_mapping_complete":False}
    if not usable:
        return [],meta,issues+["no_verified_symbol_day_mapping"],extras
    products={p for v in usable.values() for p in v}; book={}
    with ParquetSource(repo/"data_tw_public"/(_FUT+".parquet")) as snap:
        meta.append((_FUT,_identity(snap.path)))
        for dcol,pc,mc,oi,sc in (("Date","Contract","ContractMonth(Week)","OpenInterest","TradingSession"),
                                  ("日期","契約代號","到期月份(週別)","未沖銷契約數","交易時段")):
            if not {dcol,pc,mc,oi,sc}<=set(snap.schema.names): continue
            dates_raw=sorted({raw for k in usable for raw in (k,k.replace("-",""))})
            data=(_scan(snap).filter(pl.col(pc).is_in(sorted(products)) & pl.col(dcol).is_in(dates_raw))
                .select(dcol,pc,mc,oi,sc,*_capture_cols(snap)).collect())
            for row in data.iter_rows(named=True):
                d,product,month=_date(row[dcol]),row[pc],str(row[mc] or "").strip()
                if not d or product not in usable.get(d.isoformat(),()) or row[sc] not in {"一般","一般交易時段","Regular"} or not re.fullmatch(r"[0-9]{6}",month):
                    continue
                stamp=_market_clock(row,_FUT,"TAIFEX OpenAPI",_FUT_URL,d,cutoff)
                if not stamp: issues.append("unverified_futures_receipt"); continue
                val=_num(row[oi],integral=True)
                if val is None or val<0: issues.append("missing_open_interest"); continue
                _add(book,(d.isoformat(),product,month),stamp,val)
    rows=[]
    for (d,product,month),(at,val) in book.items():
        if val is None: issues.append("conflicting_open_interest")
        rows.append({"date":d,"product":product,"contract_month":month,"open_interest":val,"observed_at":at,
                     "mapping_evidence":proofs[(d,product)]})
    return rows,meta,issues+["only_verified_mapping_dates"],extras


def build_stock_source_history(repo: Path, *, symbol: str, start: str | None, end: str, category: str="holders",
                               owner: bool=False, now: datetime, limit: int=120, cursor: str | None=None,series: str | None=None) -> dict:
    """A bounded response, not a truncation of the available date range."""
    if not isinstance(category,str) or category not in _COLUMNS or not isinstance(symbol,str) or not _SYM.fullmatch(symbol) or now.utcoffset() is None:
        raise ValueError("invalid stock history request")
    lo,hi=(_date(start) if start is not None else _FLOOR),_date(end)
    if (not lo or not hi or lo>hi or lo<_FLOOR or hi>=date.max or hi>now.astimezone(_TZ).date()
            or start is not None and lo.isoformat()!=start or hi.isoformat()!=end or type(limit)!=int or not 1<=limit<=500):
        raise ValueError("invalid stock history bounds")
    if category=="holders":
        series="tdcc_official" if series is None else series
        if not isinstance(series,str) or series not in _HOLDER_SERIES:raise ValueError("unknown holder series")
    elif series is not None:raise ValueError("unexpected stock history series")
    auth="public" if series=="tdcc_official" else "owner_only"
    source,link=_ORIGINS[category]
    if category=="holders":source,_,link=_HOLDER_SERIES[series]
    cols=(("date","觀測日","","date"),*_COLUMNS[category])
    if series=="finmind_history":
        cols=tuple(("large_units_raw","上述級距 unit 原始數量","下載器未認證股數單位","number") if x[0]=="large_shares" else x for x in cols)
    result={"contract":"tw_stock_source_history_v1","symbol":symbol,"category":category,"start":start,"end":end,
        "access":auth,"status":"unavailable","origin":{"label":source,"url":link},"columns":[{"key":k,"label":l,"unit":u,"kind":t}
         for k,l,u,t in cols],"rows":[],"next_cursor":None,"reason":None,"coverage":{"complete":False},
        "note":_NOTE[category],"point_in_time":False}
    dims={"branches":["broker_id"],"futures_oi":["product","contract_month"]}.get(category,[])
    result["chart"]={"x":"date","metrics":[k for k,_,_,kind in cols if kind=="number"],
                     "series_dimensions":dims,"sum_across_series":False}
    if category=="holders":
        result.update(series=series,available_series=[{"key":k,"label":v[0],"access":v[1],"source":v[2]}
            for k,v in _HOLDER_SERIES.items() if v[1]=="public" or owner is True])
        if series=="finlab_history":result["note"]="FinLab 私人歷史的四個原始欄位；不與官方級距混算、不將來源觀測日當成公開時鐘。"
        if series=="finmind_history":result["note"]="FinMind 私人歷史，依原級距合計。unit 原欄文件稱股數、下載器未認證單位；遇 32 位整數邊界不計合計。"
    if auth=="owner_only" and owner is not True:
        result.update(status="owner_only",reason="not_licensed_for_public_redistribution")
        return result
    repo=Path(repo).resolve()
    page_hi=hi; offset=0; token=None; cutoff=now.astimezone(timezone.utc)
    if cursor is not None:
        matched=_CURSOR.fullmatch(cursor) if isinstance(cursor,str) else None
        if not matched: raise ValueError("invalid history cursor")
        token,cap,n,epoch=matched.groups(); page_hi=_date(cap); offset=int(n)
        try: cutoff=_EPOCH+timedelta(microseconds=int(epoch))
        except (ValueError,OverflowError,OSError): raise ValueError("invalid cursor clock") from None
        if not page_hi or not lo<=page_hi<=hi or cutoff>now: raise ValueError("invalid history continuation")
    page_lo=max(lo,page_hi-timedelta(days=6)) if category=="branches" else lo
    try:
        if series=="finmind_history":
            data,meta,issues,extras=_finmind_holders(repo,symbol,lo,hi,page_hi,cutoff)
            page_lo=_date(extras["first_report_in_window"]) or lo
        elif series=="finlab_history":data,meta,issues,extras=_wide(repo,symbol,page_lo,page_hi,cutoff,series)
        elif category=="holders": data,meta,issues,extras=_holders(repo,symbol,page_lo,page_hi,cutoff)
        elif category=="branches": data,meta,issues,extras=_branches(Path(repo),symbol,page_lo,page_hi,cutoff)
        elif category=="futures_oi": data,meta,issues,extras=_futures(Path(repo),symbol,page_lo,page_hi,cutoff)
        else: data,meta,issues,extras=_wide(Path(repo),symbol,page_lo,page_hi,cutoff,category)
    except _ERRORS:
        result["reason"]="source_missing_or_unverified"
        return result
    gen=_digest((symbol,start,end,category,series,auth,cutoff.isoformat(),meta))[:24]
    if token is not None and token!=gen:
        result.update(status="source_changed",reason="restart_query_for_new_generation"); return result
    data.sort(key=lambda r:(r["date"],r.get("product",""),r.get("contract_month",""),r.get("source_row",0)),reverse=True)
    rows=data[offset:offset+limit]
    if offset>len(data): raise ValueError("invalid stock history position")
    next_day=None; position=0
    if len(data)>offset+limit:
        next_day=page_hi; position=offset+limit
    elif category=="branches" and page_lo>max(lo,_date(extras["dataset_first_event"])):
        next_day=min(page_lo-timedelta(days=1),_date(extras["dataset_last_event"]))
    elif series=="finmind_history" and extras["next_older_report"]:
        next_day=_date(extras["next_older_report"])
    if next_day and next_day>=lo:
        delta=cutoff-_EPOCH
        micros=(delta.days*86400+delta.seconds)*1000000+delta.microseconds
        result["next_cursor"]=f"{gen}.{next_day.isoformat()}.{position}.{micros}"
    result.update(rows=rows,status="partial" if issues and rows else "available" if rows else "unavailable" if issues else "not_observed",
        reason=next(iter(issues),None),coverage={"complete":False,"scope":"observed_rows_only","scanned_from":page_lo.isoformat(),
        "scanned_to":page_hi.isoformat(),"page_rows":len(rows),"window_observed_rows":len(data),"issues":sorted(set(issues)),
        "snapshot_generation":gen,"snapshot_cutoff":cutoff.isoformat(),**extras})
    return result
