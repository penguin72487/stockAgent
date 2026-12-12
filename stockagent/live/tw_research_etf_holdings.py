"""Private, receipt-bound ETF look-through. A basket, index or share count is not a NAV weight."""
from __future__ import annotations

from bisect import bisect_right
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import lru_cache
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import parse_qs, urlsplit

import polars as pl

from downloader.parquet_integrity import parquet_receipt_error
from stockagent.data.partitioned_parquet import ParquetSource, resolve_source
from stockagent.live import tw_research_stock_sources as history

_FM = "TaiwanStockActiveETFHolding"
_DAILY = "tw_active_etf_holdings_daily"
_ARCHIVE = "tw_active_etf_holdings_history"
_SEMI = "tw_fund_holdings_semiannual"
_BASIC = "tw_etf_basic_info"
_FM_LINK = "https://finmind.github.io/tutor/TaiwanMarket/Chip/"
_TWSE_LINK = "https://www.twse.com.tw/zh/ETFortune/"
_CLOCK = history._TZ
_SAFE_SYMBOL = history._SYM
_HEAD = re.compile(r"([a-f0-9]{24})\.([0-9]{4}-[0-9]{2}-[0-9]{2})\.([0-9]{1,7})\.([0-9]{12,17})")
_COLS = (
    ("date","持股基準日","","date"),("component_id","成分代碼","","text"),("component_name","成分名稱","","text"),
    ("asset_type","資產類別","","text"),("weight_pct","基金淨資產權重","%","number"),
    ("comparison_weight_pct","比較基金權重","%","number"),("shared_min_weight_pct","共同成分取較低權重","%","number"),
    ("quantity_raw","原始持有數量","見原始單位","number"),("unit","原始單位","","text"),
    ("market_value","列報市值","原幣","number"),("currency","原幣","","text"),
    ("reported_ownership_pct","占被投資公司發行股份比例（非基金權重）","%","number"),
    ("provider_weight_raw","未核實口徑的來源 weight 原值","","number"),
)
_SOURCE = {_FM:("FinMind・主動式 ETF 每日持股",_FM_LINK),
           _ARCHIVE:("FinLab・主動式 ETF 歷史成分（原表）","https://finlab.finance/data/"),
           _DAILY:("FinLab・主動式 ETF 每日成分（原表）","https://finlab.finance/data/"),
           _SEMI:("FinLab・基金半年報：資產負債表日持股","https://mops.twse.com.tw/")}
_PRIORITY = (_FM, _SEMI, _ARCHIVE, _DAILY)


def _dec(value):
    if value is None or isinstance(value,bool): return None
    try:
        v=Decimal(str(value))
        return v if v.is_finite() and abs(v)<Decimal("1e31") else None
    except (InvalidOperation,ValueError,OverflowError): return None


def _number(raw):
    v=_dec(raw)
    if v is None:return None
    if v==v.to_integral_value():return int(v) if abs(v)<=2**53-1 else str(int(v))
    return float(v)


def _clean(value):
    t=history._text(value)
    return None if not t or t.casefold() in {"nan","none","null","n/a","-","--","－"} else t


def _day(x):
    if isinstance(x,str) and re.fullmatch(r"[0-9]{3}[0-9]{4}",x):
        x=f"{int(x[:3])+1911:04d}-{x[3:5]}-{x[5:]}"
    return history._date(x)


@lru_cache(maxsize=2)
def _listed_snapshots(path,generation):
    """Decode the official projection once per immutable source, never one decision per wall clock."""
    source="twse_etf_fund_basic";snap=ParquetSource(path)
    cols=["基金代號","基金中文名稱","基金簡稱","上市日期","基金類型","是否包含國外成分股","出表日期",
          "_data_gov_id","_resource",*history._capture_cols(snap)]
    with snap:
        rows=snap.read(columns=cols).to_pylist()
    parsed=[];far=datetime.max.replace(tzinfo=timezone.utc)
    for row in rows:
        sym=str(row["基金代號"] or "").strip();listed=_day(row["上市日期"]);d=_day(row["出表日期"])
        at=history._market_clock(row,source,"data.gov.tw / TWSE","https://mopsfin.twse.com.tw/opendata/t187ap47_L.csv",d,far)
        if (not at or not listed or not _SAFE_SYMBOL.fullmatch(sym) or str(row["_data_gov_id"])!="157399"
                or row["_resource"]!="resource_0"):continue
        parsed.append((sym,d,at,(source,_clean(row["基金簡稱"]),_clean(row["基金中文名稱"]),listed,
                              _clean(row["基金類型"]),_clean(row["是否包含國外成分股"]))))
    if history._identity(resolve_source(path))!=generation:raise ValueError("ETF identity source changed")
    return snap,parsed


def _listing(repo,cutoff):
    """A listed ticker is not a fund identifier; tie any MOPS join to an exact, unique legal name."""
    entries={};meta=[]; issues=[]; dates={}
    for source in ("twse_etf_fund_basic",_BASIC):
        try:
            if source==_BASIC:
                with history._fin(repo/"data_finlab",source,cutoff) as (snap,receipt,stamp):
                    fields=["symbol","stock_id","證券簡稱","上市日期","ETF詳情頁","MOPS基金名稱"]
                    data=snap.read(columns=fields).to_pylist();meta.append((source,receipt["sha256"],stamp))
                for row in data:
                    sym=row["symbol"]; url=urlsplit(str(row["ETF詳情頁"] or "")); listed=_day(row["上市日期"])
                    if (not isinstance(sym,str) or not _SAFE_SYMBOL.fullmatch(sym) or sym!=row["stock_id"] or not listed
                            or url.scheme!="https" or url.netloc!="www.twse.com.tw"
                            or url.path not in (f"/zh/ETFortune-institute/etfInfo/{sym}", f"/zh/ETFortune/etfInfo/{sym}")): continue
                    entries.setdefault(sym,[]).append((source,_clean(row["證券簡稱"]),_clean(row["MOPS基金名稱"]),listed,None,None))
            else:
                root=repo/"data_tw_public"/(source+".parquet")
                generation=history._identity(resolve_source(root));snap,parsed=_listed_snapshots(root,generation)
                snap.verify();boundary=cutoff.isoformat()
                for sym,d,at,val in parsed:
                    if at>boundary:continue
                    daily=dates.setdefault(sym,{})
                    if d not in daily or at>daily[d][0]:daily[d]=(at,val)
                    elif at==daily[d][0] and val!=daily[d][1]:daily[d]=(at,None)
                for sym,ds in dates.items():
                    entry=ds[max(ds)][1]
                    if entry:entries.setdefault(sym,[]).append(entry)
                snap.verify();meta.append((source,generation))
        except history._ERRORS:issues.append("listing_source_unavailable:"+source)
    registry={};byname={}
    for sym,items in entries.items():
        days={i[3] for i in items};names={i[2] for i in items if i[2]}
        if len(days)!=1:issues.append("conflicting_listing_date");continue
        primary=next((i for i in items if i[0]=="twse_etf_fund_basic"),items[0])
        proof=dates.get(sym,{})
        registry[sym]={"name":primary[1],"listed_on":primary[3],"domestic_dates":sorted(proof),
                       "domestic_status":{d:bool(v and v[5]=="否") for d,(_,v) in proof.items()},
                       "kind":primary[4],"legal_name":next(iter(names)) if len(names)==1 else None}
        for name in names: byname.setdefault(name,set()).add(sym)
    return registry,{n:next(iter(v)) for n,v in byname.items() if len(v)==1 and registry[next(iter(v))]["legal_name"]==n},meta,issues


def _task_heads(repo,lo,hi):
    root=(repo/"data_finmind/sponsor").resolve(); issues=[]; entries={}
    try:
        db=sqlite3.connect((root/"queue.sqlite3").as_uri()+"?mode=ro",uri=True,timeout=0.5)
        try:
            db.execute("PRAGMA query_only=ON")
            tasks=db.execute("SELECT partition,receipt_path,rows FROM tasks WHERE dataset=? AND data_id='' AND state='complete' "
                "AND partition BETWEEN ? AND ? ORDER BY partition DESC",(_FM,lo.isoformat(),hi.isoformat())).fetchall()
        finally:db.close()
    except history._ERRORS:return {},["finmind_task_registry_unavailable"]
    for day,relative,n in tasks:
        try:
            d=_day(day);head=Path("receipts")/_FM/"all"/(str(day)+".json")
            if d is None or day!=d.isoformat() or relative!=str(head) or type(n)!=int or n<=0:raise ValueError("invalid ETF task")
            entries[d]=(n,history._identity(root/head))
        except history._ERRORS:issues.append("invalid_finmind_task_receipt")
    return entries,issues


@lru_cache(maxsize=12)
def _fm_bound(root,day,nrows,generation):
    head=root/"receipts"/_FM/"all"/(day+".json")
    if head.is_symlink() or head.stat().st_size>2*1024**2:raise ValueError("unsafe receipt")
    r=json.loads(head.read_bytes());rel=Path(str(r.get("parquet_path","")))
    if (r.get("dataset")!=_FM or r.get("data_id")!="" or r.get("partition")!=day or r.get("kind")!="day" or
            r.get("status")!="complete" or r.get("rows")!=nrows or r.get("historical_point_in_time") is not False
            or r.get("source_first_date")!=day or r.get("source_last_date")!=day or ".." in rel.parts
            or not rel.is_relative_to(Path("parquet")/_FM/"all"/day) or not (root/rel).resolve().is_relative_to(root/"parquet"/_FM)
            or parquet_receipt_error(root,r)):raise ValueError("unverified ETF source")
    source=ParquetSource(root/rel)
    if source.rows!=nrows or history._identity(head)!=generation:raise ValueError("changed ETF source")
    return source,r


def _fm_day(repo,d,head,cutoff):
    root=(repo/"data_finmind/sponsor").resolve(); k=d.isoformat();snap,r=_fm_bound(root,k,*head);at=history._instant(r.get("fetched_at_utc"))
    if at is None or at>cutoff or d>at.astimezone(_CLOCK).date(): raise ValueError("unverified ETF receipt clock")
    fields=["date","stock_id","component_stock_id","component_stock_name","asset_type","shares","weight","market_value","currency"]
    snap.verify()
    with snap:
        rows=snap.read(columns=fields).to_pylist()
    if history._identity(root/"receipts"/_FM/"all"/(k+".json"))!=head[1]:raise ValueError("ETF day head changed")
    out={}
    for row in rows:
        if _day(row["date"])!=d:raise ValueError("ETF observation escaped source day")
        sym=row["stock_id"]
        if not isinstance(sym,str) or not _SAFE_SYMBOL.fullmatch(sym):raise ValueError("ambiguous ETF owner in report")
        unit=_clean(row["asset_type"]); amount=_number(row["shares"]); weight=_number(row["weight"])
        currency=_clean(row["currency"]); mv=_number(row["market_value"])
        uncertain_zero=(mv==0 and weight not in (None,0))
        out.setdefault(sym,[]).append({"date":k,"component_id":_clean(row["component_stock_id"]),
            "component_name":_clean(row["component_stock_name"]),"asset_type":unit,"quantity_raw":amount,
            "unit":{"stock":"股","futures":"口","bond":"面額"}.get(unit,"來源原單位"),"shares":amount if unit=="stock" else None,
            "weight_pct":weight,"market_value":None if uncertain_zero else mv,"market_value_raw":mv,
            "currency":currency,"value_status":"zero_with_nonzero_weight_unverified" if uncertain_zero else
                        "currency_not_observed" if mv is not None and not currency else "as_reported",
            "source_observed_at":at.isoformat(),"source_available_at":None,"source_id":_FM})
    return out


def _constituent_date(row,stamp):
    """This feed can link issuer pages. A known basket never becomes holdings."""
    d=_day(row.get("nav_date")); report=_day(row.get("date"))
    when=history._instant(stamp); captured=history._instant(row.get("captured_at"))
    endpoint=str(row.get("source_url") or "").casefold()
    if (not d or not report or not when or not d<=report<=when.astimezone(_CLOCK).date()
            or any(x in endpoint for x in ("pcf","/buysale/","creationbasket","redemption","申購買回","申贖"))
            or captured and (captured>when or d>captured.astimezone(_CLOCK).date())):return None
    return d


@lru_cache(maxsize=4)
def _fl_catalog(snap,stamp):
    fields=["stock_id","symbol","nav_date","date"]
    fields.extend(k for k in ("captured_at","source_url") if k in snap.schema.names)
    combos=history._scan(snap).select(fields).unique().collect()
    out={}
    for row in combos.iter_rows(named=True):
        fund=row["stock_id"]; d=_constituent_date(row,stamp)
        if fund==row["symbol"] and d and isinstance(fund,str) and _SAFE_SYMBOL.fullmatch(fund):
            out.setdefault(fund,set()).add(d)
    return out


def _fl_rows(snap,key,symbol,day,stamp,cutoff):
    available=set(snap.schema.names)
    req=["stock_id","symbol","date","nav_date","constituent_id","constituent_name","shares","weight"]
    if not set(req)<=available:raise ValueError("unexpected FinLab constituent table")
    optional=[x for x in ("source_url","source_query_date","captured_at","key_date") if x in available]
    t=(history._scan(snap).filter((pl.col("stock_id")==pl.lit(symbol))&(pl.col("symbol")==pl.lit(symbol))
        &(pl.col("nav_date")==pl.lit(day.isoformat()))).select(*req,*optional).collect())
    rows=[]
    for raw in t.iter_rows(named=True):
        captured=history._instant(raw.get("captured_at")); source_day=_day(raw["date"])
        if _constituent_date(raw,stamp)!=day or captured and captured>cutoff:continue
        rows.append({"date":day.isoformat(),"component_id":_clean(raw["constituent_id"]),"component_name":_clean(raw["constituent_name"]),
           "asset_type":"provider_constituent","quantity_raw":_number(raw["shares"]),"unit":"來源 shares 原值",
           "shares":None,"weight_pct":None,"provider_weight_raw":_number(raw["weight"]),
           "market_value":None,"currency":None,"source_id":key,"source_observed_at":stamp,
           "source_available_at":None,"provider_capture":captured.isoformat() if captured else None,
           "provider_report_date":source_day.isoformat()})
    return rows


def _semi_rows(snap,byname,registry,cutoff,stamp):
    cols=["fund_id","fund_name","snapshot_date","stock_id","symbol","stock_name","shares","nav_weight_pct",
        "reported_ownership_pct","ownership_basis","market_value_twd","source_available_at","source_file","source_page","source_url"]
    if not set(cols)<=set(snap.schema.names): raise ValueError("unknown semiannual form")
    result={}; ids={}
    for r in snap.read(columns=cols).to_pylist():
        sym=byname.get(r["fund_name"]);day=_day(r["snapshot_date"]);at=history._instant(r["source_available_at"])
        if (not sym or not day or day<registry[sym]["listed_on"] or not at or not day<=at.astimezone(_CLOCK).date()
                or at>cutoff or at>history._instant(stamp)):continue
        fid=str(r["fund_id"] or "");m=re.fullmatch(r"(A[0-9]{5}):(D[0-9]{2,3})",fid)
        u=urlsplit(str(r["source_url"] or "")); doc=str(r["source_file"] or "")
        if not m or u.scheme!="https" or u.netloc!="doc.twse.com.tw" or u.path!="/server-java/t57sb01" or (
            parse_qs(u.query).get("co_id")!=[m[1]] or not re.fullmatch(r"[0-9]{4}_[0-9]{2}_"+m[1]+"_"+m[2]+r"\.pdf",doc)
            or r["symbol"]!=r["stock_id"] or not _clean(r["stock_id"])):continue
        basis=_clean(r["ownership_basis"])
        ids.setdefault((sym,day),set()).add(fid)
        result.setdefault((sym,day),[]).append({"date":day.isoformat(),"component_id":r["stock_id"],"component_name":_clean(r["stock_name"]),
            "asset_type":"stock","weight_pct":_number(r["nav_weight_pct"]),"quantity_raw":_number(r["shares"]),"unit":"股",
            "shares":_number(r["shares"]),"market_value":_number(r["market_value_twd"]),"currency":"TWD",
            "reported_ownership_pct":_number(r["reported_ownership_pct"]) if basis and ("已發行股份" in basis or "發行股數" in basis) else None,
            "reported_ratio_raw":_number(r["reported_ownership_pct"]),"ownership_basis":basis,
            "source_id":_SEMI,"source_observed_at":stamp,"source_available_at":at.isoformat(),
            "report_file":doc,"report_page":_number(r["source_page"]),"fund_identifier":fid})
    return {k:v for k,v in result.items() if len(ids[k])==1}


def _isin(s):
    if not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}[0-9]",s):return False
    digits="".join(str(ord(x)-55) if x.isalpha() else x for x in s)
    return sum((n*2)//10+(n*2)%10 if i%2 else n for i,n in enumerate(map(int,digits[::-1])))%10==0


def _security_key(row,listing):
    asset=row.get("asset_type");code=row.get("component_id") or "";ccy=row.get("currency")
    if asset in ("stock","etf","bond","provider_constituent") and _isin(code):return ("isin",code)
    if asset=="stock":
        match=re.fullmatch(r"([A-Z0-9][A-Z0-9.-]{0,16})[ .](TW|TWO|US|HK|JP|LN)",code)
        if match:return (match[2],match[1])
        d=_day(row.get("date")); days=listing.get("domestic_dates",[])
        i=bisect_right(days,d)-1 if d and days else -1
        if (i>=0 and (d-days[i]).days<=35 and listing["domestic_status"][days[i]] and _SAFE_SYMBOL.fullmatch(code)):
            return ("TW",code)
    if asset=="cash" and code in ("現金","Cash","Cash balance") and isinstance(ccy,str) and re.fullmatch("[A-Z]{3}",ccy):
        return ("cash",ccy)
    return None


def _weights(rows,listing):
    """Separate observed matching identities from permission to claim a full-fund result."""
    reasons=set(); weights={}; forbidden=set();reported=Decimal(0);n=0
    if not rows: reasons.add("missing_disclosure")
    if rows and any(r["source_id"]!=_FM for r in rows): reasons.add("whole_portfolio_not_attested")
    for r in rows:
        v=_dec(r.get("weight_pct")); k=_security_key(r,listing)
        if v is None:reasons.add("missing_nav_weight")
        else:
            reported+=v;n+=1
            if v<0:reasons.add("negative_or_derivative_weight")
        if k is None:reasons.add("unresolved_asset_identity");continue
        if k in weights or k in forbidden:
            forbidden.add(k);weights.pop(k,None);reasons.add("duplicate_asset_identity");continue
        # Store even missing/negative weights to detect a second row for this identity.
        weights[k]=v
    if not n or reported!=Decimal(100):reasons.add("reported_weights_do_not_reconcile_to_100")
    return {k:v for k,v in weights.items() if v is not None and v>=0},reported if n else None,sorted(reasons)


def _compare(primary,peer,listing,other):
    a,total,first=_weights(primary,listing);b,other_total,second=_weights(peer,other)
    ids={k for r in primary if (k:=_security_key(r,listing)) is not None}
    other_ids={k for r in peer if (k:=_security_key(r,other)) is not None}
    common=set(a)&set(b); values={k:min(a[k],b[k]) for k in common}; subtotal=sum(values.values(),Decimal(0))
    count_common=len(ids&other_ids)
    recognized=bool(a) and bool(b) and subtotal<=100 and (bool(common) or count_common==0)
    blockers=sorted(set(first)|set(second))
    return {"shared_count":count_common if ids and other_ids else None,"shared_weighted_count":len(common) if ids and other_ids else None,
        "shared_reported_weight_pct":float(subtotal) if recognized else None,
        "weighted_overlap_pct":float(subtotal) if not blockers else None,
        "comparison_status":"verified_reported_weights" if not blockers else "partial_or_unverified",
        "comparison_observed_weight_pct":float(other_total) if other_total is not None else None,
        "comparison_blockers":blockers}, b,values


class _QueryError(ValueError):
    pass


def _empty(symbol,asof,start,end,compare):
    return {"contract":"tw_etf_composition_v1","category":"etf_composition","symbol":symbol,"as_of_date":asof,
        "start":start,"end":end,"compare":compare,"access":"owner_only","status":"unavailable","reason":None,"rows":[],
        "columns":[{"key":k,"label":l,"unit":u,"kind":t} for k,l,u,t in _COLS],"available_compare":[],"next_cursor":None,
        "origin":{"label":"既有 ETF 持股原始披露","url":_TWSE_LINK},"point_in_time":False,
        "summary":{"holdings_date":None,"source":None,"weighted_overlap_pct":None,"shared_reported_weight_pct":None,
                   "shared_count":None,"comparison_status":"not_requested" if not compare else "missing_disclosure"},
        "coverage":{"complete":False},"note":"按實際持股基準日回看；取得日期不是持股日或模型當時可知的時間。不以 PCF、張數或個股股權比例代替 NAV 權重。"}


def _build(repo, *, symbol, asof, start, end, now, cursor, compare, limit, owner):
    d=_day(asof);low=_day(start) if start is not None else date(1900,1,1);high=_day(end) if end is not None else d
    if (not isinstance(symbol,str) or not _SAFE_SYMBOL.fullmatch(symbol) or compare is not None and
        (not isinstance(compare,str) or not _SAFE_SYMBOL.fullmatch(compare) or compare==symbol) or now.utcoffset() is None
        or not d or d.isoformat()!=asof or d>now.astimezone(_CLOCK).date() or not low or not high or not low<=high<=d
        or start is not None and low.isoformat()!=start or end is not None and high.isoformat()!=end
        or type(limit)!=int or not 1<=limit<=500): raise _QueryError("invalid ETF lookup or period")
    result=_empty(symbol,asof,start,end,compare)
    if owner is not True:result.update(status="owner_only",reason="not_licensed_for_public_redistribution");return result
    repo=Path(repo).resolve();cutoff=now.astimezone(timezone.utc);cap=high;at_index=0;sent=None
    if cursor is not None:
        m=_HEAD.fullmatch(cursor) if isinstance(cursor,str) else None
        if not m:raise _QueryError("invalid ETF cursor")
        sent,cd,pos,t=m.groups();cap=_day(cd);at_index=int(pos)
        try:cutoff=history._EPOCH+timedelta(microseconds=int(t))
        except OverflowError:raise _QueryError("invalid ETF clock") from None
        if not cap or not low<=cap<=high or cutoff>now:raise _QueryError("invalid ETF continuation")
    registry,byname,meta,issues=_listing(repo,cutoff)
    if symbol not in registry:result.update(reason="listed_etf_identity_not_verified");return result
    listing=registry[symbol]; low=max(low,listing["listed_on"])
    if high<low:result.update(reason="period_precedes_verified_listing");return result
    heads,err=_task_heads(repo,low,high);issues.extend(err);meta.append((_FM,sorted(heads.items())))
    from contextlib import ExitStack
    with ExitStack() as stack:
        tables={};catalogs={};semi={}
        for key in (_SEMI,_ARCHIVE,_DAILY):
            try:
                snap,r,at=stack.enter_context(history._fin(repo/"data_finlab",key,cutoff))
                meta.append((key,r["sha256"],at));tables[key]=(snap,at)
                if key==_SEMI:semi=_semi_rows(snap,byname,registry,cutoff,at)
                else:catalogs[key]=_fl_catalog(snap,at)
            except history._ERRORS:issues.append("source_missing_or_unverified:"+key)
        gen=history._digest((symbol,asof,start,end,compare,cutoff.isoformat(),meta))[:24]
        if sent and sent!=gen:result.update(status="source_changed",reason="restart_query_for_new_generation");return result
        # The explicitly named index ETF class is not a member of the FinMind
        # *active-only* dataset. Never derive this distinction from ticker suffix.
        passive=isinstance(listing["kind"],str) and "指數" in listing["kind"] and "主動" not in listing["kind"]
        days=set() if passive else set(heads)
        days.update(day for fund,day in semi if fund==symbol)
        for c in catalogs.values():days.update(c.get(symbol,()))
        def coverage_dates(key,observations,scope):
            observed=sorted(d for d in observations if low<=d<=high)
            return {"source_id":key,"scope":scope,"dates":len(observed),"first":observed[0].isoformat() if observed else None,
                    "last":observed[-1].isoformat() if observed else None}
        inventory=[coverage_dates(_FM,heads,"whole_market_complete_tasks_not_per_etf"),
                   coverage_dates(_SEMI,[dt for sid,dt in semi if sid==symbol],"verified_fund_report_dates"),
                   *[coverage_dates(key,c.get(symbol,()),"native_constituent_date_candidates") for key,c in catalogs.items()]]
        dates=sorted((x for x in days if low<=x<=cap),reverse=True)
        for nd,day in enumerate(dates):
            fm={}
            if day in heads:
                try:fm=_fm_day(repo,day,heads[day],cutoff)
                except history._ERRORS:issues.append("finmind_day_unverified:"+day.isoformat())
            def select(sym):
                if not sym or sym not in registry or registry[sym]["listed_on"]>day:return [],None
                if fm.get(sym):return fm[sym],_FM
                if semi.get((sym,day)):return semi[(sym,day)],_SEMI
                for key in (_ARCHIVE,_DAILY):
                    if day in catalogs.get(key,{}).get(sym,()):
                        snap,stamp=tables[key];rows=_fl_rows(snap,key,sym,day,stamp,cutoff)
                        if rows:return rows,key
                return [],None
            main,source=select(symbol)
            if not main:continue
            if at_index>=len(main) and at_index:raise _QueryError("ETF cursor past end of snapshot")
            peers=set(fm)|{sid for sid,dt in semi if dt==day}
            for c in catalogs.values():peers.update(s for s,ds in c.items() if day in ds)
            result["available_compare"]=[{"key":sid,"label":registry[sid]["name"] or sid} for sid in sorted(peers-{symbol})
                                         if sid in registry and registry[sid]["listed_on"]<=day]
            _,weight,blockers=_weights(main,listing)
            availability=[r.get("source_available_at") for r in main]
            ss=result["summary"];ss.update(holdings_date=day.isoformat(),source=source,holding_count=len(main),
                observed_weight_pct=float(weight) if weight is not None else None,full_weight_evidence=not blockers,
                full_weight_blockers=blockers,source_observed_at=max(r["source_observed_at"] for r in main),
                source_available_at=max(availability) if all(availability) else None)
            ss["source_scope"]=("observed_semiannual_positions" if source==_SEMI else "provider_constituents_not_whole_portfolio"
                                if source in {_ARCHIVE,_DAILY} else "provider_daily_portfolio")
            ss["disclosure_clock"]=("published_after_snapshot_date" if ss["source_available_at"] and
                history._instant(ss["source_available_at"]).astimezone(_CLOCK).date()>day else "source_publication_recorded"
                if ss["source_available_at"] else "receipt_only_publication_time_unknown")
            ordered=sorted(main,key=lambda r:(r.get("weight_pct") is None,-(_dec(r.get("weight_pct")) or 0),str(r.get("component_id")),str(r.get("component_name"))))
            batch=[dict(r) for r in ordered[at_index:at_index+limit]]
            if compare:
                peer,peer_source=select(compare)
                if not peer:ss["comparison_status"]="no_same_date_disclosure";ss["comparison_blockers"]=["no_same_date_disclosure"]
                else:
                    stats,b,minima=_compare(main,peer,listing,registry[compare]);ss.update(stats,comparison_source=peer_source)
                    for row in batch:
                        ident=_security_key(row,listing);row["comparison_weight_pct"]=float(b[ident]) if ident in b else None
                        row["shared_min_weight_pct"]=float(minima[ident]) if ident in minima else None
            if at_index+limit<len(main):nxt,off=day,at_index+limit
            elif nd+1<len(dates):nxt,off=dates[nd+1],0
            else:nxt=None
            if nxt:
                delta=cutoff-history._EPOCH;micros=(delta.days*86400+delta.seconds)*1000000+delta.microseconds
                result["next_cursor"]=f"{gen}.{nxt.isoformat()}.{off}.{micros}"
            label,link=_SOURCE[source]
            result.update(status="available" if not blockers else "partial",reason=None if not blockers else "observed_holdings_not_complete_weights",
                origin={"label":label,"url":link},rows=batch,coverage={"complete":False,"scope":"selected_fund_and_observed_disclosure",
                "selected_snapshot_rows":len(main),"returned_rows":len(batch),"generation":gen,"knowledge_cutoff":cutoff.isoformat(),
                "source_ranges":inventory,"unmerged_sources":True,"issues":sorted(set(issues))})
            return result
    result.update(reason="no_verified_composition_in_period",coverage={"complete":False,"source_ranges":inventory,"issues":sorted(set(issues))})
    return result


def build_etf_composition(repo, *, symbol, asof, start=None, end=None, now, cursor=None, compare=None, limit=120, owner=False):
    """NAV/portfolio dates are not disclosure clocks. Never merge two sources into one portfolio."""
    try:
        return _build(repo,symbol=symbol,asof=asof,start=start,end=end,now=now,cursor=cursor,compare=compare,limit=limit,owner=owner)
    except _QueryError:
        raise
    except history._ERRORS as exc:
        result=_empty(symbol,asof,start,end,compare)
        result.update(status="source_changed" if "changed" in str(exc).lower() else "unavailable",reason="source_unverified_retry")
        return result
