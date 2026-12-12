"""Typed dispatch for the private Taiwan research workbench (not a query server)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
import re
from urllib.parse import parse_qs

from .tw_signal_research import normalize_symbol


CONTRACT = "tw_research_library_v1"
# One registry supplies the navigation, availability request and presentation.
# A view is a semantic family, not an endpoint that accepts a data path.
TOPICS = {
    "market": {
        "breadth": ("市場廣度", "breadth"),
        "calendar": ("行事曆", "events"),
        "news": ("新聞", "events"),
        "institutions": ("法人資金動向", "flows"),
        "sectors": ("類股與板塊輪動", "rotation"),
        "macro": ("總經原生期別", "trends"),
        "futures_night": ("期貨夜盤", "contracts"),
        "global_indices": ("海外指數", "trends"),
        "greeks": ("選擇權希臘字母", "sensitivities"),
        "liquidations": ("台指期權強平／代沖銷", "liquidations"),
    },
    "stock": {
        "holders": ("集保持股分級", "trends"),
        "branches": ("券商分點", "ranking"),
        "etf_nav": ("ETF 淨值與折溢價", "trends"),
        "etf_composition": ("ETF 持股與重疊", "holdings"),
        "governance": ("治理與董事會", "events"),
        "futures_oi": ("個股期貨未平倉", "contracts"),
    },
}

TOPIC_GROUPS = {
    "市場全貌": ("breadth","sectors","global_indices"),
    "籌碼與衍生品": ("institutions","futures_night","greeks","liquidations"),
    "事件與經濟": ("calendar","news","macro"),
    "籌碼與治理": ("holders","branches","governance"),
    "ETF 與個股期貨": ("etf_nav","etf_composition","futures_oi"),
}
GREEKS_SERIES = (
    ("model_straddle_delta", "策略模型｜跨式 Delta"),
    ("official_contract_delta", "期交所｜逐契約 Delta 取得快照"),
    ("option_chain_analytics", "臺指選擇權｜希臘字母、未平倉分布與最大痛點"),
)


def research_library_query(raw: str) -> dict:
    if len(raw) > 2000:
        raise ValueError("research query too long")
    fields = parse_qs(
        raw, keep_blank_values=True, strict_parsing=True, max_num_fields=15
    )
    if any(
        len(v) != 1 or not v[0] or any(ord(c) < 32 for c in v[0])
        for v in fields.values()
    ):
        raise ValueError("invalid research parameter")
    q = {k: v[0] for k, v in fields.items()}
    kind = q.get("kind", "topics")
    required, optional = {
        "topics": ({"scope"}, set()),
        "market_prices": ({"asof"}, {"start","end"}),
        "stock_news": ({"symbol", "asof"}, {"start", "end", "cursor"}),
        "topic": (
            {"scope", "topic", "asof"},
            {"symbol", "start", "end", "cursor", "series","compare"},
        ),
        "datasets": (set(), set()),
        "members": ({"dataset"}, {"offset", "q", "members_revision","start","end","symbol"}),
        "columns": (
            {"dataset", "members_revision", "member"},
            {"q", "offset", "version"},
        ),
        "records": (
            {"dataset", "members_revision", "member", "version", "field"},
            {"position", "symbol", "start", "end"},
        ),
        "profile": (
            {"dataset","members_revision","member","version","field"},
            {"symbol","start","end"},
        ),
    }.get(kind, (None, None))
    if (
        required is None
        or not required <= set(q)
        or set(q) - (required | optional | {"kind"})
    ):
        raise ValueError("invalid fields for research query")
    if "scope" in q and q["scope"] not in TOPICS:
        raise ValueError("unknown research scope")
    if "topic" in q and (
        q["topic"] not in TOPICS[q["scope"]]
        or (q["scope"] == "stock") != ("symbol" in q)
    ):
        raise ValueError("unknown topic or market/security mismatch")
    if q.get("topic") == "liquidations" and "cursor" in q:
        raise ValueError("case inventory has no cursor")
    if "series" in q and not (
        q.get("topic") == "global_indices"
        and re.fullmatch(r"\^[A-Za-z0-9][A-Za-z0-9.=_-]{0,39}", q["series"])
        or q.get("topic") == "futures_night"
        and re.fullmatch(r"[A-Z0-9]{1,12}", q["series"])
        or q.get("topic") == "greeks"
        and q["series"] in {key for key, _ in GREEKS_SERIES}
        or q.get("topic") == "calendar" and q["series"] in {"exchange_holidays","mof_announcements"}
        or q.get("topic") == "news" and q["series"] in {"finmind_headlines","archive_headlines","archive_undated"}
        or q.get("topic") == "holders"
        and q["series"] in {"tdcc_official", "finlab_history", "finmind_history"}
    ):
        raise ValueError("invalid series selector")
    if "symbol" in q:
        q["symbol"] = normalize_symbol(q["symbol"])
        if not q["symbol"]:
            raise ValueError("invalid Taiwan security")
    if "compare" in q:
        q["compare"]=normalize_symbol(q["compare"])
        if q.get("topic")!="etf_composition" or not q["compare"] or q["compare"]==q.get("symbol"):
            raise ValueError("invalid ETF comparison")
    for key in ("start", "end", "asof"):
        if key in q and date.fromisoformat(q[key]).isoformat() != q[key]:
            raise ValueError("expected ISO date")
    if q.get("end") and q.get("start", q["end"]) > q["end"]:
        raise ValueError("reversed date range")
    for key in ("offset", "member", "position"):
        if key in q:
            if not re.fullmatch(r"[0-9]{1,16}", q[key]):
                raise ValueError("invalid page position")
            q[key] = int(q[key])
    for key in ("members_revision", "version"):
        if key in q and not re.fullmatch("[0-9a-f]{24}", q[key]):
            raise ValueError("invalid source version")
    if (
        "dataset" in q
        and not re.fullmatch(r"[a-zA-Z0-9][\w:.-]{0,159}", q["dataset"])
        or len(q.get("field", "")) > 320
        or len(q.get("q", "")) > 120
        or len(q.get("cursor", "")) > 700
    ):
        raise ValueError("invalid selection")
    return dict(q, kind=kind)


def build_research_library(*, repo: Path, query: dict, now: datetime, owner: bool):
    if not owner:
        raise PermissionError("owner research is not a public/member route")
    kind = query["kind"]
    if kind == "stock_news":
        from .tw_research_stock_news import read_stock_news

        return read_stock_news(repo, symbol=query["symbol"], asof=query["asof"], start=query.get("start"),
                               end=query.get("end"), cursor=query.get("cursor"), now=now, owner=owner)
    if kind=="market_prices":
        from .tw_signal_research import build_market_price_history
        asof=query["asof"];end=query.get("end",asof);start=query.get("start")
        if asof>now.date().isoformat() or end>asof or start and start>end:
            raise ValueError("out-of-scope market observation")
        return {"contract":CONTRACT,"read_only":True,"kind":kind,"asof":asof,"start":start,"end":end,
                "series":build_market_price_history(repo/"data_tw_public",asof=asof,start=start,end=end,now=now)}
    if kind not in {"topics", "topic"}:
        from .tw_research_archive import build_archive

        return build_archive(repo, query, owner=owner)
    scope = query["scope"]
    out = {"contract": CONTRACT, "read_only": True, "scope": scope, "kind": kind}
    greek_series = [{"key":key,"label":label} for key,label in GREEKS_SERIES]
    if kind == "topics":
        return {
            **out,
            "topics": [
                {"key": k, "label": v[0], "view": v[1],
                 "group":next(g for g,topics in TOPIC_GROUPS.items() if k in topics),
                 **({"available_series":greek_series} if k=="greeks" else {})}
                for k, v in TOPICS[scope].items()
            ],
        }
    topic, asof = query["topic"], query["asof"]
    end = query.get("end", asof)
    if (
        asof > now.date().isoformat()
        or (end > asof and topic != "calendar")
        or query.get("start", end) > end
    ):
        raise ValueError("out-of-scope research date")
    out.update(
        topic=topic,
        label=TOPICS[scope][topic][0],
        view=TOPICS[scope][topic][1],
        asof=asof,
        start=query.get("start"),
        end=end,
        symbol=query.get("symbol"),
    )
    if topic=="news" and query.get("series") in {"archive_headlines","archive_undated"}:
        from .tw_research_news_archive import build_archive_news
        out["sections"]=[build_archive_news(repo,asof=asof,start=query.get("start"),end=end,now=now,
            series=query["series"],cursor=query.get("cursor"),owner=owner)]
    elif topic=="calendar" and query.get("series")=="mof_announcements":
        from .tw_research_release_calendar import fiscal_calendar
        out["sections"]=[fiscal_calendar(repo,asof=asof,start=query.get("start"),end=end,now=now,
            cursor=query.get("cursor"),owner=owner)]
    elif topic=="breadth":
        from .tw_research_breadth import build_market_breadth
        # The landing view needs several observed dates, not 120 source-date
        # receipts on every visit. The fenced cursor reaches the entire range.
        out["sections"]=[build_market_breadth(repo,asof=asof,start=query.get("start"),end=end,
            now=now,cursor=query.get("cursor"),limit=14,owner=owner)]
    elif topic=="greeks" and query.get("series")=="option_chain_analytics":
        from .tw_research_options_analytics import build_option_analytics
        out["sections"]=[build_option_analytics(repo,asof=asof,start=query.get("start"),end=end,
            now=now,cursor=query.get("cursor"),owner=owner)]
        for column in out["sections"][0]["columns"]:
            column["exact"] = True
    elif topic == "liquidations":
        from .tw_research_liquidations import build_liquidation_observations

        out["sections"] = [
            build_liquidation_observations(repo=repo, asof=asof, start=query.get("start"), end=end, now=now)
        ]
    elif topic=="etf_composition":
        from .tw_research_etf_holdings import build_etf_composition
        out["sections"]=[build_etf_composition(repo,symbol=query["symbol"],asof=asof,start=query.get("start"),end=end,
            now=now,cursor=query.get("cursor"),compare=query.get("compare"),limit=120,owner=owner)]
    elif scope == "stock":
        from .tw_research_stock_sources import build_stock_source_history

        result = build_stock_source_history(
            repo,
            symbol=query["symbol"],
            start=query.get("start"),
            end=end,
            category=topic,
            owner=owner,
            now=now,
            limit=120,
            cursor=query.get("cursor"),
            **({"series": query["series"]} if "series" in query else {}),
        )
        out["sections"] = [result]
    else:
        from .tw_research_market_sources import build_market_source_observations

        result = build_market_source_observations(
            repo,
            day=asof,
            now=now,
            owner=owner,
            start=query.get("start"),
            end=end,
            section=topic,
            limit=120,
            cursor=query.get("cursor"),
            **({"series": query["series"]} if "series" in query and topic not in {"calendar","news"} else {}),
        )
        out["sections"] = result["sections"]
    if topic=="calendar":
        for section in out["sections"]:
            section["available_series"]=[{"key":"exchange_holidays","label":"證交所｜交易行事曆"},
                                         {"key":"mof_announcements","label":"財政部｜實際統計發布日"}]
    if topic=="news":
        for section in out["sections"]:
            section["available_series"]=[{"key":"finmind_headlines","label":"FinMind｜已下載的每日新聞"},
                {"key":"archive_headlines","label":"多來源封存｜有來源日期的標題"},
                {"key":"archive_undated","label":"多來源封存｜沒有來源日期的標題"}]
    if topic=="greeks":
        # One temporarily unavailable source must never remove its siblings or
        # cancel their requests when the date controls reset.
        for section in out["sections"]:
            section["available_series"]=greek_series
    return out
