"""Read-only production sampling of every admitted stock/market research topic.

This is a display smoke test, not a full rehash of every source or an opening
audit. No credentials, downloaded records, news text or private holdings are
written to the receipt. Usage: python -m scripts.audit_tw_research_topic_matrix --help
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import json
from pathlib import Path
from subprocess import SubprocessError
from time import monotonic
from urllib.parse import urlencode, urlsplit

from downloader.artifact_io import atomic_write_json
from scripts.verify_tw_research_access import _request


def matrix(base, asof, end, stock, fund, active, compare):
    u=urlsplit(base)
    if not (u.hostname in {"127.0.0.1","::1","localhost"} or
            u.scheme=="https" and u.netloc=="penguin72487.ddnsgeek.com"):
        raise ValueError("select the private router HTTPS origin or a local owner listener")
    if u.hostname=="penguin72487.ddnsgeek.com":
        code,raw=_request(base,"/_vpn/identity")
        if code!=200 or json.loads(raw).get("role")!="owner":raise ValueError("not an owner route")

    def get(q):
        code,body=_request(base,"/tw-day-trade/api/research-library?"+urlencode(q))
        if code!=200:raise ValueError(f"HTTP {code}")
        r=json.loads(body)
        if r.get("read_only") is not True:raise ValueError("expected a read-only research response")
        return r

    outcomes=[]
    for scope in ("market","stock"):
        registry=get(dict(kind="topics",scope=scope))
        if registry.get("scope")!=scope or registry.get("contract")!="tw_research_library_v1":raise ValueError("wrong source menu")
        for topic in registry["topics"]:
            k=topic["key"];q=dict(kind="topic",scope=scope,topic=k,asof=asof,end=end)
            if scope=="stock":q["symbol"]=fund if k=="etf_nav" else active if k=="etf_composition" else stock
            variants=({"calendar":["mof_announcements"],"news":["archive_headlines","archive_undated"],
                       "global_indices":["^GSPC"],"greeks":["official_contract_delta"],"futures_night":["MTX"],
                       "holders":["finlab_history","finmind_history"]}.get(k,[]))
            for selector in [None,*variants]+(["pair"] if k=="etf_composition" else []):
                start=monotonic();sample=dict(q);label=dict(scope=scope,topic=k,symbol=q.get("symbol"),selector=selector)
                if selector=="pair":sample["compare"]=compare
                elif selector:sample["series"]=selector
                try:
                    seen=set()
                    while True:
                        r=get(sample)
                        if (r.get("contract")!="tw_research_library_v1" or r.get("scope")!=scope or r.get("topic")!=k
                                or r.get("asof")!=asof or r.get("symbol")!=q.get("symbol") or len(r.get("sections",[]))!=1):
                            raise ValueError("inconsistent source response")
                        s=r["sections"][0];seq=s.get("series")
                        n=len(s.get("rows",[]))+len(s.get("upcoming",[]))
                        if isinstance(seq,list):
                            n+=sum(len(x["series"]) for x in seq if isinstance(x,dict) and "series" in x)
                        nxt=s.get("next_cursor")
                        if not (s["status"]=="search_continues" and not n and nxt and len(seen)<16):break
                        if nxt in seen:raise ValueError("repeated cursor")
                        seen.add(nxt);sample["cursor"]=nxt
                    label.update(status=s["status"],page_observations=n,pages_requested=len(seen)+1,
                                 observed=n>0,origin_choices=len(s.get("available_series",[])))
                except (ValueError,TypeError,KeyError,OSError,RuntimeError,SubprocessError) as exc:
                    label.update(status="check_failed",error_type=type(exc).__name__,observed=False)
                outcomes.append(dict(label,elapsed_ms=round((monotonic()-start)*1000,2)))
    families=get(dict(kind="datasets"))
    if families.get("contract")!="tw_research_archive_v1":raise ValueError("wrong archive")
    return {"origin":base,"asof":asof,"end":end,"views":outcomes,"observed":sum(v["observed"] for v in outcomes),
            "registered_families":dict(Counter(v["family"] for v in families["datasets"])),
            "scope":"first matched page per named selection; not proof of exhaustive history, live capture, or return"}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for name,default in (("base","http://127.0.0.1:8771"),("stock","2330"),("fund","0050"),("active","00980A"),("compare","00981A")):
        parser.add_argument("--"+name,default=default)
    parser.add_argument("--asof",required=True,type=date.fromisoformat)
    parser.add_argument("--end",type=date.fromisoformat)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--require-observed",action="store_true")
    args=parser.parse_args()
    if args.output.exists():parser.error("choose a new receipt path")
    r=matrix(args.base,args.asof.isoformat(),(args.end or args.asof).isoformat(),args.stock,args.fund,args.active,args.compare)
    atomic_write_json(args.output,r,durable=True)
    print(f"{r['observed']}/{len(r['views'])} observed; {sum(r['registered_families'].values())} registered families")
    raise SystemExit(int(any(v["status"]=="check_failed" or args.require_observed and not v["observed"] for v in r["views"])))
