"""Read-only Taiwan stock breadth: the venue's stock classifications, not code shapes.

TWSE's second (all-security) column includes warrants/ETFs. TPEx's daily quote
report also contains ETFs. Neither can serve as the denominator for stocks.
Keep exchange totals, dated issuer samples, and sector price-index returns
as distinct observations with independent evidence and clocks.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from bisect import bisect_left
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import date, datetime, time
from functools import lru_cache
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from stockagent.live import tw_research_macro as macro
from stockagent.live.tw_research_market_sources import _iso, _valid_clock


CONTRACT = "tw_private_stock_breadth_v1"
_TW = macro._TW
_TSE = "twse_daily_ohlcv"
_OTC = "tpex_api_tpex_mainborad_highlight"  # spelling of the official endpoint
_OTC_URL = "https://www.tpex.org.tw/openapi/v1/tpex_mainborad_highlight"
_SOURCE_LINKS = {
    "TWSE": "https://data.gov.tw/dataset/18409",
    "TPEx": "https://data.gov.tw/dataset/11369",
}
_LABELS = {"TWSE": "上市", "TPEx": "上櫃"}
# Stable official industry-code dictionaries, independent of any issuer's
# membership. The issuer's native report (not this dictionary) selects its code.
_COMMON_INDUSTRIES = {
    "02": "食品工業",
    "03": "塑膠工業",
    "04": "紡織纖維",
    "05": "電機機械",
    "06": "電器電纜",
    "08": "玻璃陶瓷",
    "10": "鋼鐵工業",
    "11": "橡膠工業",
    "14": "建材營造",
    "15": "航運業",
    "20": "其他",
    "21": "化學工業",
    "22": "生技醫療業",
    "23": "油電燃氣業",
    "24": "半導體業",
    "25": "電腦及週邊設備業",
    "26": "光電業",
    "27": "通信網路業",
    "28": "電子零組件業",
    "29": "電子通路業",
    "30": "資訊服務業",
    "31": "其他電子業",
}
_VENUE_INDUSTRIES = {
    "TWSE": {
        "01": "水泥工業",
        "09": "造紙工業",
        "12": "汽車工業",
        "17": "金融保險",
        "18": "貿易百貨",
        "19": "綜合",
    },
    "TPEx": {"17": "金融業", "32": "文化創意業", "33": "農業科技業", "80": "管理股票"},
}
_NEW_INDUSTRIES = {
    "35": "綠能環保",
    "36": "數位雲端",
    "37": "運動休閒",
    "38": "居家生活",
}
_INDUSTRY_AMENDMENT = "2023-07-03"
_INDUSTRY_SOURCES = [
    {
        "label": "TWSE 產業別代碼表",
        "url": "https://www.twse.com.tw/staticFiles/product/broker/O-104-A10%20TWSE%E8%A1%8C%E5%8B%95%E8%B3%87%E8%A8%8A%E5%82%B3%E8%BC%B8%E4%BD%9C%E6%A5%AD%E6%89%8B%E5%86%8A%28B.11.16%29%28201902%29.pdf",
    },
    {
        "label": "TWSE 2023 年增修說明",
        "url": "https://eshop.twse.com.tw/zh/news/detail/0000000087e9b84901886b8d31700023",
    },
    {
        "label": "TPEx 收市後交易資訊格式・產業別代碼",
        "url": "https://www.tpex.org.tw/storage/regular_system/新版收市後交易資訊格式說明(V1.33版).pdf",
    },
]
_RAW = re.compile(r"[a-f0-9]{64}")
_UINT = r"(?:0|[1-9][0-9]*|[1-9][0-9]{0,2}(?:,[0-9]{3})+)"
_LIMIT = re.compile(rf"({_UINT})\(({_UINT})\)")
_PERCENT = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)")
_DIMS = {
    "TWSE": (
        "twse_listed_company_basic",
        "出表日期",
        "公司代號",
        "產業別",
        "TWSE OpenAPI",
        "https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
    ),
    "TPEx": (
        "tpex_basic_company",
        "Date",
        "SecuritiesCompanyCode",
        "SecuritiesIndustryCode",
        "TPEx OpenAPI",
        "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
    ),
}


def _nat(v):
    s = str(v).strip()
    if len(s) > 20 or not re.fullmatch(_UINT, s):
        raise ValueError("invalid native count")
    n = int(s.replace(",", ""))
    if n > 2**53 - 1:
        raise ValueError("unsafe count")
    return n


def _industry_label(venue, raw, earliest, last):
    if raw == "unknown":
        return "未提供或分類衝突"
    code = raw.zfill(2)
    label = _VENUE_INDUSTRIES[venue].get(code, _COMMON_INDUSTRIES.get(code))
    if code == "16":
        label = (
            "觀光餐旅"
            if earliest >= _INDUSTRY_AMENDMENT
            else ("觀光事業" if last < _INDUSTRY_AMENDMENT else "觀光事業／餐旅")
        )
    elif earliest >= _INDUSTRY_AMENDMENT:
        label = label or _NEW_INDUSTRIES.get(code)
    return f"{label}（{code}）" if label else f"產業 {raw}"


def _clock(day, stamp):
    at = macro._clock(stamp)
    return at if at and datetime.combine(_iso(day), time(13, 30), _TW) <= at else None


def _report_url(raw, day):
    try:
        u = urlsplit(raw)
        p = parse_qs(u.query, strict_parsing=True)
    except (ValueError, TypeError, AttributeError):
        return None
    if (
        u.netloc not in ("www.twse.com.tw", "wwwc.twse.com.tw", "wwwc2.twse.com.tw")
        or u.scheme != "https"
        or u.path not in ("/rwd/zh/afterTrading/MI_INDEX", "/exchangeReport/MI_INDEX")
        or u.fragment
        or p.get("date") != [day.replace("-", "")]
        or p.get("response") != ["json"]
    ):
        return None
    return p["type"][0] if p.get("type") in (["ALLBUT0999"], ["ALL"]) else None


@lru_cache(maxsize=3)
def _receipts(path, generation):
    """One small causal index per source generation; never scan 5M quote rows for headline counts."""
    found = defaultdict(set)
    if path.is_symlink() or path.resolve(strict=True) != path:
        raise ValueError("redirected journal")
    with path.open("rb") as f:
        for raw in f:
            if not raw.endswith(b"\n"):
                break  # unfinished append has no receipt
            data = json.loads(raw)
            if (
                not isinstance(data, dict)
                or data.get("status") != "data"
                or data.get("dataset") != _TSE
                or data.get("source") not in ("network", "raw_bootstrap")
            ):
                continue
            day = data.get("date")
            sha = data.get("raw_sha256")
            size = data.get("raw_size")
            if (
                not isinstance(day, str)
                or not _RAW.fullmatch(str(sha))
                or type(size) is not int
                or not 0 < size <= 64 * 1024**2
            ):
                continue
            try:
                _iso(day)
            except ValueError:
                continue
            mode = _report_url(data.get("url"), day)
            at = _clock(day, data.get("recorded_at_utc"))
            if not mode or not at or data.get("raw_path") != f"raw/{_TSE}/{day}.json":
                continue
            found[day].add((at, sha, size, mode))
    if macro._stat(path) != generation:
        raise ValueError("journal changed during read")
    return {d: tuple(sorted(rows, reverse=True)) for d, rows in found.items()}


def _facts(
    venue,
    d,
    basis,
    at,
    advances,
    declines,
    unchanged,
    nontraded,
    no_comp,
    total,
    *,
    up_limit=None,
    down_limit=None,
    unknown=0,
):
    eligible = advances + declines + unchanged
    if (
        min(advances, declines, unchanged, nontraded, unknown, total) < 0
        or eligible + nontraded + (no_comp or 0) + unknown != total
        or up_limit is not None
        and not 0 <= up_limit <= advances
        or down_limit is not None
        and not 0 <= down_limit <= declines
    ):
        raise ValueError("unreconciled native breadth")
    return {
        "date": d,
        "market": venue,
        "label": _LABELS[venue],
        "basis": basis,
        "observed_at": at,
        "advances": advances,
        "declines": declines,
        "unchanged": unchanged,
        "nontraded": nontraded,
        "no_comparison": no_comp,
        "unknown": unknown,
        "limit_up": up_limit,
        "limit_down": down_limit,
        "total": total,
        "eligible": eligible,
        "net_advances": advances - declines,
        "advance_pct": 100 * advances / eligible if eligible else None,
        "net_pct": 100 * (advances - declines) / eligible if eligible else None,
    }


def _stock_counts(payload):
    tables = [
        t
        for t in payload["tables"]
        if isinstance(t, dict) and t.get("title") == "漲跌證券數合計"
    ]
    if len(tables) != 1:
        return None
    table = tables[0]
    fields = table.get("fields", [])
    if (
        not isinstance(fields, list)
        or fields.count("股票") != 1
        or fields.count("類型") != 1
    ):
        return None
    key, pos = fields.index("類型"), fields.index("股票")
    values = {}
    for row in table.get("data", []):
        if not isinstance(row, list) or len(row) != len(fields):
            raise ValueError("unexpected summary row")
        name = row[key]
        if name in values:
            raise ValueError("duplicate native category")
        values[name] = row[pos]
    required = {"上漲(漲停)", "下跌(跌停)", "持平", "未成交", "無比價"}
    if set(values) != required:
        return None
    up, down = (
        _LIMIT.fullmatch(str(values[n]).strip()) for n in ("上漲(漲停)", "下跌(跌停)")
    )
    if not up or not down:
        raise ValueError("unidentified limit/count value")
    return (
        _nat(up[1]),
        _nat(down[1]),
        _nat(values["持平"]),
        _nat(values["未成交"]),
        _nat(values["無比價"]),
        _nat(up[2]),
        _nat(down[2]),
    )


def _sector_pcts(payload):
    """Native signed percentage, not closing-index level or a total-return index."""
    selected = [
        t
        for t in payload["tables"]
        if isinstance(t, dict)
        and re.fullmatch(
            r"(?:[0-9]{2,3}年[0-9]{2}月[0-9]{2}日\s+)?價格指數\(臺灣證券交易所\)",
            str(t.get("title", "")),
        )
    ]
    if len(selected) != 1:
        return ()
    t = selected[0]
    stated = re.match(r"([0-9]{2,3})年([0-9]{2})月([0-9]{2})日", t["title"])
    if (
        stated
        and f"{int(stated[1]) + 1911:04d}{stated[2]}{stated[3]}" != payload["date"]
    ):
        return ()
    cols = t.get("fields", [])
    if (
        not isinstance(cols, list)
        or cols.count("指數") != 1
        or cols.count("漲跌百分比(%)") != 1
    ):
        return ()
    i, j = cols.index("指數"), cols.index("漲跌百分比(%)")
    vals = {}
    for row in t.get("data", []):
        if not isinstance(row, list) or len(row) != len(cols):
            continue
        name, s = row[i], str(row[j]).strip()
        if not isinstance(name, str) or not re.fullmatch(
            r"[\u3400-\u9fff]{1,30}類指數", name
        ):
            continue
        value = float(s) if _PERCENT.fullmatch(s) and len(s) < 30 else None
        if value is not None and (not math.isfinite(value) or value < -100):
            value = None
        vals[name] = value if name not in vals or vals[name] == value else None
    return tuple(sorted((key, val) for key, val in vals.items() if val is not None))


@lru_cache(maxsize=400)
def _report(path, gen, sha, day, mode):
    b = path.read_bytes()
    if (
        len(b) != gen[2]
        or hashlib.sha256(b).hexdigest() != sha
        or macro._stat(path) != gen
    ):
        raise ValueError("report digest changed")
    d = json.loads(b)
    native = day.replace("-", "")
    if (
        not isinstance(d, dict)
        or d.get("date") != native
        or d.get("stat") != "OK"
        or d.get("type") != mode
        or not isinstance(d.get("tables"), list)
        or not isinstance(d.get("params"), dict)
        or d["params"].get("date") != native
        or d["params"].get("type") != mode
    ):
        raise ValueError("wrong report clock or type")
    try:
        counts = _stock_counts(d)
        reason = None if counts is not None else "stock_only_column_not_published"
    except (TypeError, ValueError):
        counts, reason = None, "inconsistent_official_counts"
    return counts, _sector_pcts(d), reason


def _twse(root, day, versions, cutoff):
    eligible = [r for r in versions if r[0] <= cutoff]
    if not eligible:
        return None, (), "not_known_at_cutoff"
    at, sha, size, mode = eligible[0]
    if any(r[:1] == (at,) and r[1:] != (sha, size, mode) for r in eligible[1:]):
        return None, (), "conflicting_receipts"
    for path in (
        root / "raw" / _TSE / f"{day}.json",
        root / "raw/.close_evidence" / sha / _TSE / f"{day}.json",
    ):
        if path.is_symlink() or path.resolve(strict=False) != path:
            return None, (), "redirected_source"
        if not path.is_file():
            continue
        gen = macro._stat(path)
        if size != gen[2]:
            continue
        try:
            counts, rotation, cause = _report(path, gen, sha, day, mode)
            if macro._stat(path) != gen:
                continue
        except (OSError, TypeError, ValueError, KeyError):
            continue
        stamp = at.isoformat()
        sec = [
            {
                "date": day,
                "market": "TWSE",
                "industry": n,
                "value": v,
                "unit": "%",
                "basis": "exchange_sector_price_index_change",
                "observed_at": stamp,
            }
            for n, v in rotation
        ]
        if counts is None:
            return None, sec, cause
        adv, dec, flat, unmatched, no_cmp, up_lim, down_lim = counts
        try:
            row = _facts(
                "TWSE",
                day,
                "official_stock_column",
                stamp,
                adv,
                dec,
                flat,
                unmatched,
                no_cmp,
                adv + dec + flat + unmatched + no_cmp,
                up_limit=up_lim,
                down_limit=down_lim,
            )
        except ValueError:
            return None, sec, "inconsistent_official_counts"
        return (
            {
                **row,
                "source_sha256": sha,
                "denominator_basis": "官方股票分類合計；非整體證券",
            },
            sec,
            None,
        )
    return None, (), "recorded_report_bytes_unavailable"


@lru_cache(maxsize=64)
def _tpex_document(path, generation, sha):
    if generation[2] > 8 * 1024**2:
        raise ValueError("invalid daily summary size")
    body = path.read_bytes()
    if hashlib.sha256(body).hexdigest() != sha or macro._stat(path) != generation:
        raise ValueError("changed OTC daily summary")
    data = json.loads(body)
    if not isinstance(data, list) or not all(isinstance(row, dict) for row in data):
        raise ValueError("invalid OTC daily summary")
    return data


def _tpex_rows(root, src, cutoff):
    names = [
        "Date",
        "ListedCompanyNumbers",
        "PriceRiseCompanyNumbers",
        "PriceDeclineCompanyNumbers",
        "PriceFlatCompanyNumbers",
        "UnmatchedCompanyNumbersSuspensionStocksIncluded",
        "LimitUpCompanyNumbers",
        "LimitDownCompanyNumbers",
        "_dataset",
        "_source",
        "_url",
        "_downloaded_at_utc",
        "_payload_sha256",
    ]
    seen = {}
    for raw, n, up, down, flat, unmatched, a, b, ds, source, url, clock, sha in (
        src.scan().select(*names).unique().collect().iter_rows()
    ):
        if (
            ds != _OTC
            or source not in ("TPEX OpenAPI", "TPEx OpenAPI")
            or url != _OTC_URL
            or not re.fullmatch(r"[0-9]{7}", str(raw))
            or not _RAW.fullmatch(str(sha))
        ):
            continue
        try:
            day = date(int(raw[:3]) + 1911, int(raw[3:5]), int(raw[5:])).isoformat()
        except (TypeError, ValueError):
            continue
        at = _clock(day, clock)
        if not at or at > cutoff:
            continue
        try:
            path = root / "raw" / _OTC / (sha[:16] + ".json")
            if path.resolve(strict=True) != path:
                raise ValueError("redirected OTC summary")
            gen = macro._stat(path)
            original = _tpex_document(path, gen, sha)
            values = (raw, n, up, down, flat, unmatched, a, b)
            if macro._stat(path) != gen or [
                tuple(row.get(k) for k in names[:8])
                for row in original
                if row.get("Date") == raw
            ] != [values]:
                raise ValueError("normalized OTC summary differs from native row")
            n, up, down, flat, unmatched, a, b = map(
                _nat, (n, up, down, flat, unmatched, a, b)
            )
            current = _facts(
                "TPEx",
                day,
                "official_company_counts",
                at.isoformat(),
                up,
                down,
                flat,
                unmatched,
                None,
                n,
                up_limit=a,
                down_limit=b,
                unknown=n - up - down - flat - unmatched,
            )
            current.update(
                source_sha256=sha,
                denominator_basis="官方上櫃家數；未成交含停止買賣，未另列無比價",
            )
        except (OSError, ValueError, TypeError):
            current = None
        prev = seen.get(day)
        if prev is None or at > prev[0]:
            seen[day] = (at, current)
        elif at == prev[0] and prev[1] != current:
            seen[day] = (at, None)
    return {d: v for d, (_, v) in seen.items()}


def _native_roc(day):
    d = _iso(day)
    return f"{d.year - 1911:03d}{d.month:02d}{d.day:02d}"


def _profile_frame(src, venue, cutoff):
    import polars as pl

    dataset, day_key, symbol, industry, source, url = _DIMS[venue]
    raw = pl.col(day_key).cast(pl.String)
    valid, stamp = _valid_clock("_downloaded_at_utc", cutoff)
    day = pl.concat_str(
        (raw.str.slice(0, 3).cast(pl.Int32, strict=False) + 1911).cast(pl.String),
        raw.str.slice(3, 2),
        raw.str.slice(5, 2),
        separator="-",
    ).str.to_date("%Y-%m-%d", strict=False)
    return (
        src.scan()
        .filter(
            (pl.col("_dataset") == dataset)
            & (pl.col("_source") == source)
            & (pl.col("_url") == url)
            & raw.str.contains(r"^[0-9]{7}$")
            & valid
        )
        .select(
            raw.alias("native"),
            day.cast(pl.String).alias("d"),
            pl.col(symbol).cast(pl.String).str.strip_chars().alias("sid"),
            pl.col(industry).cast(pl.String).str.strip_chars().alias("industry"),
            stamp.alias("at"),
            pl.col("_payload_sha256").alias("sha"),
        )
        .filter(
            pl.col("d")
            <= pl.col("at").dt.convert_time_zone(str(_TW)).dt.date().cast(pl.String)
        )
    )


def _quote_frame(src, venue, cutoff, days):
    import polars as pl
    from stockagent.live.public_daily_quotes import read_verified_date_projection

    is_tw = venue == "TWSE"
    ds = _TSE if is_tw else "tpex_daily_ohlcv"
    symbol, vol, close, change = (
        ("證券代號", "成交股數", "收盤價", "漲跌價差")
        if is_tw
        else ("代號", "成交股數", "收盤", "漲跌")
    )
    valid, stamp = _valid_clock("_downloaded_at_utc", cutoff)
    d = pl.col("date").cast(pl.String)
    url = pl.col("_url")
    if is_tw:
        official = (
            url.str.contains(
                r"^https://(?:www|wwwc|wwwc2)\.twse\.com\.tw/(?:rwd/zh/afterTrading|exchangeReport)/MI_INDEX\?"
            )
            & (
                url.str.extract(r"[?&]date=([0-9]{8})(?:&|$)", 1)
                == d.str.replace_all("-", "")
            )
            & url.str.contains(r"[?&]type=(?:ALLBUT0999|ALL)(?:&|$)")
        )
    else:
        official = (
            url.str.contains(
                r"^https://www\.tpex\.org\.tw/www/zh-tw/afterTrading/otc\?"
            )
            & (
                url.str.extract(r"[?&]date=([0-9]{4}/[0-9]{2}/[0-9]{2})(?:&|$)", 1)
                == d.str.replace_all("-", "/")
            )
            & url.str.contains(r"[?&]type=EW(?:&|$)")
        )
    closing = (d + pl.lit("T13:30:00+08:00")).str.to_datetime(
        format="%+", time_zone="UTC", strict=False
    )

    def number(name, dtype):
        text = pl.col(name).cast(pl.String).str.strip_chars()
        # Only a correctly grouped native numeric cell may supply a zero or sign.
        numeric = r"^[+-]?(?:[0-9]+|[1-9][0-9]{0,2}(?:,[0-9]{3})+)(?:\.[0-9]+)?$"
        return pl.when(text.str.contains(numeric)).then(
            text.str.replace_all(",", "").cast(dtype, strict=False)
        )

    columns = [
        symbol,
        vol,
        close,
        change,
        "date",
        "_dataset",
        "_source",
        "_url",
        "_downloaded_at_utc",
    ]
    if is_tw:
        columns.append("漲跌(+/-)")
    # Push the date projection through the canonical, footer-pruned scanner
    # before any string clock/URL parsing on the multi-million-row archive.
    page = read_verified_date_projection(
        src, start=min(days), end=max(days), columns=columns
    )
    f = (
        pl.from_arrow(page)
        .lazy()
        .filter(
            d.is_in(days)
            & (pl.col("_dataset") == ds)
            & (pl.col("_source") == venue)
            & official
            & valid
            & (stamp >= closing)
        )
        .select(
            d.alias("d"),
            pl.col(symbol).cast(pl.String).str.strip_chars().alias("sid"),
            stamp.alias("at"),
            number(vol, pl.Int64).alias("vol"),
            number(close, pl.Float64).alias("close"),
            number(change, pl.Float64).alias("delta"),
            pl.col(change).cast(pl.String).str.strip_chars().alias("raw_delta"),
            pl.col("漲跌(+/-)").cast(pl.String).str.strip_chars().alias("sign")
            if is_tw
            else pl.lit(None).alias("sign"),
        )
    )
    traded = (pl.col("vol") > 0) & pl.col("close").is_finite() & (pl.col("close") > 0)
    delta = pl.col("delta")
    sign = pl.col("sign")
    if is_tw:
        up = (sign == "+") & (delta > 0)
        down = (sign == "-") & (delta > 0)
        flat = (sign == "") & (delta == 0)
        incomparable = sign == "X"
    else:
        up = delta > 0
        down = delta < 0
        flat = delta == 0
        incomparable = pl.col("raw_delta").is_in(
            ["除權", "除息", "除權息", "不比價", "無比價"]
        )
    relation = (
        pl.when(pl.col("vol") == 0)
        .then(pl.lit("nontraded"))
        .when(traded & incomparable)
        .then(pl.lit("no_comparison"))
        .when(traded & up)
        .then(pl.lit("advances"))
        .when(traded & down)
        .then(pl.lit("declines"))
        .when(traded & flat)
        .then(pl.lit("unchanged"))
        .otherwise(pl.lit("unknown"))
    )
    return (
        f.filter(pl.col("at") == pl.col("at").max().over("d"))
        .with_columns(relation.alias("direction"))
        .group_by("d", "sid")
        .agg(
            pl.when(pl.col("direction").n_unique() == 1)
            .then(pl.col("direction").first())
            .otherwise(pl.lit("unknown"))
            .alias("direction"),
            pl.col("at").first().alias("quote_at"),
        )
    )


def _cohort(profile, quotes, venue, cutoff, days):
    import polars as pl

    # Select only same-native-date rosters; never use the latest stock list to
    # reinterpret an older session. One complete captured cohort, not mixed rows.
    pf = (
        profile.filter(pl.col("native").is_in([_native_roc(d) for d in days]))
        .filter(pl.col("at") == pl.col("at").max().over("d"))
        .filter(
            (pl.col("sha").n_unique().over("d") == 1)
            & pl.col("sha").str.contains(r"^[a-f0-9]{64}$").all().over("d")
        )
        .filter(pl.col("sid").str.contains(r"^[A-Za-z0-9]{2,12}$"))
        .group_by("d", "sid")
        .agg(
            pl.when(pl.col("industry").n_unique() == 1)
            .then(pl.col("industry").first())
            .otherwise(None)
            .alias("industry"),
            pl.col("at").first().alias("roster_at"),
            pl.col("sha").first().alias("roster_sha"),
        )
        .collect()
    )
    if pf.is_empty():
        return {}, []
    q = _quote_frame(quotes, venue, cutoff, pf["d"].unique().to_list()).collect()
    if q.is_empty():
        return {}, []
    quote_meta = {
        d: (n, at)
        for d, n, at in q.group_by("d")
        .agg(pl.len(), pl.col("quote_at").first())
        .iter_rows()
    }
    joined = pf.join(q, on=["d", "sid"], how="left")
    grouped = defaultdict(lambda: defaultdict(Counter))
    populations = defaultdict(set)
    clocks = {}
    witnesses = {}
    for d, sid, ind, roster_at, roster_sha, direction, _ in joined.iter_rows():
        populations[d].add(sid)
        if d not in quote_meta:
            continue
        membership = (
            ind
            if isinstance(ind, str) and re.fullmatch(r"[0-9]{1,3}", ind)
            else "unknown"
        )
        grouped[d][membership][direction or "unmatched"] += 1
        clocks[d] = max(roster_at, quote_meta[d][1]).astimezone(_TW).isoformat()
        witnesses[d] = (
            roster_sha,
            roster_at.astimezone(_TW).isoformat(),
            quote_meta[d][1].astimezone(_TW).isoformat(),
        )
    boards = {}
    industries = []
    roster_days = sorted(populations)
    for d, groups in sorted(grouped.items()):
        counts = Counter()
        for industry, items in sorted(groups.items()):
            counts += items
            tagged = _sample_fact(venue, d, clocks[d], items)
            industries.append(
                {
                    **tagged,
                    "industry_code": industry,
                    "label": f"{_LABELS[venue]} · {_industry_label(venue, industry, d, d)}",
                }
            )
        board = _sample_fact(venue, d, clocks[d], counts)
        pop = populations[d]
        idx = bisect_left(roster_days, d)
        prior = roster_days[idx - 1] if idx else None
        board.update(
            roster_source_sha256=witnesses[d][0],
            roster_observed_at=witnesses[d][1],
            quotes_observed_at=witnesses[d][2],
            quote_rows_outside_roster=quote_meta[d][0]
            - (len(pop) - counts["unmatched"]),
            previous_roster_date=prior,
            added_since_previous_roster=len(pop - populations[prior])
            if prior
            else None,
            removed_since_previous_roster=len(populations[prior] - pop)
            if prior
            else None,
        )
        boards[d] = board
    return boards, industries


def _sample_fact(venue, d, at, c):
    return {
        **_facts(
            venue,
            d,
            "matched_dated_issuer_sample",
            at,
            c["advances"],
            c["declines"],
            c["unchanged"],
            c["nontraded"],
            c["no_comparison"],
            sum(c.values()),
            unknown=c["unknown"] + c["unmatched"],
        ),
        "unmatched_issuers": c["unmatched"],
        "unclassified_quote": c["unknown"],
        "denominator_basis": "同日公司表的證券代號；未配對與無法解讀的價量不計入可比較分母",
    }


def _section():
    return {
        "key": "breadth",
        "label": "市場廣度與產業比較",
        "contract": CONTRACT,
        "access": "owner_only",
        "read_only": True,
        "source_label": "臺灣證券交易所／證券櫃檯買賣中心",
        "source_url": _SOURCE_LINKS["TWSE"],
        "sources": [
            {"label": "集中市場漲跌證券數統計表", "url": _SOURCE_LINKS["TWSE"]},
            {"label": "上櫃股票市場現況", "url": _SOURCE_LINKS["TPEx"]},
            *_INDUSTRY_SOURCES,
        ],
        "grain": "交易日 × 市場；上漲占比 = 上漲 / (上漲＋下跌＋持平)",
        "note": "上市採股票欄，上櫃採公司家數。漲停、跌停已含於漲跌家數。官方缺值時另標同日公司配對樣本，不把 ETF、權證或今日成分回填舊日。",
        "rows": [],
        "sample_rows": [],
        "series": [],
        "cross_market": [],
        "heatmaps": [],
        "gaps": [],
        "status": "not_observed",
        "next_cursor": None,
        "coverage": {
            "source_start": None,
            "source_end": None,
            "page_start": None,
            "page_end": None,
            "complete": False,
            "basis": "下載器報表／公司快照日期外框，不保證每天有可比較股票分類",
            "by_market": {},
        },
    }


def _matrix(key, label, unit, dates, items, native):
    group = "industry" if native else "industry_code"
    axis = sorted({r[group] for r in items})
    position = {name: i for i, name in enumerate(axis)}
    dpos = {d: i for i, d in enumerate(dates)}

    def empty():
        return [[None] * len(axis) for _ in dates]

    values = empty()
    denom = empty() if not native else None
    total = empty() if not native else None
    for r in items:
        x, y = dpos[r["date"]], position[r[group]]
        values[x][y] = r["value"] if native else r["net_pct"]
        if not native:
            denom[x][y], total[x][y] = r["eligible"], r["total"]
    return {
        "key": key,
        "label": label,
        "unit": unit,
        "dates": dates,
        "categories": [
            {
                "key": v,
                "label": v
                if native
                else _industry_label(items[0]["market"], v, dates[0], dates[-1]),
            }
            for v in axis
        ],
        "values": values,
        **({} if native else {"denominators": denom, "totals": total}),
    }


def _assemble(out, day_rows, matched, sector, industry, days):
    seq = defaultdict(list)
    official_by = {}
    sample_by = {}
    for d in days:
        for venue in _LABELS:
            row = day_rows.get((d, venue))
            sample = matched.get((d, venue))
            if not row and not sample:
                continue
            if sample:
                out["sample_rows"].append(sample)
                sample_by[d, venue] = sample
            if row:
                official_by[d, venue] = row
                if sample:
                    row = {
                        **row,
                        "matched_eligible": sample["eligible"],
                        "matched_total": sample["total"],
                    }
            out["rows"].append(row or sample)
            for x in (row, sample):
                if not x:
                    continue
                for metric, unit, title in (
                    ("advance_pct", "%", "上漲占比"),
                    ("net_pct", "%", "淨上漲占比"),
                    ("net_advances", "家", "上漲減下跌"),
                ):
                    scope = (
                        "同日公司樣本"
                        if x["basis"] == "matched_dated_issuer_sample"
                        else "官方股票"
                    )
                    skey = f"{venue.lower()}_{x['basis']}_{metric}"
                    seq[skey, f"{_LABELS[venue]}｜{scope}｜{title}", unit].append(
                        {
                            "date": d,
                            "period": d,
                            "value": x[metric],
                            "eligible": x["eligible"],
                            "total": x["total"],
                            "observed_at": x["observed_at"],
                        }
                    )
        for basis, look in (
            ("official", official_by),
            ("matched_dated_issuer_sample", sample_by),
        ):
            a, b = look.get((d, "TWSE")), look.get((d, "TPEx"))
            if a and b and a["eligible"] and b["eligible"]:
                out["cross_market"].append(
                    {
                        "date": d,
                        "market": "TWSE−TPEx",
                        "basis": basis,
                        "unit": "百分點",
                        "advance_pct_spread": a["advance_pct"] - b["advance_pct"],
                        "net_pct_spread": a["net_pct"] - b["net_pct"],
                        "listed_eligible": a["eligible"],
                        "otc_eligible": b["eligible"],
                        "observed_at": max(
                            macro._clock(a["observed_at"]),
                            macro._clock(b["observed_at"]),
                        ).isoformat(),
                    }
                )
    out["series"] = [
        {"key": k, "label": label, "unit": unit, "series": points}
        for (k, label, unit), points in seq.items()
    ]
    if sector:
        out["heatmaps"].append(
            _matrix(
                "twse_sector_price_change",
                "上市類股價格指數｜單日漲跌",
                "%",
                days,
                sector,
                True,
            )
        )
    for venue in _LABELS:
        related = [v for v in industry if v["market"] == venue and v["date"] in days]
        if related:
            out["heatmaps"].append(
                _matrix(
                    f"{venue.lower()}_industry_net_breadth",
                    _LABELS[venue] + "公司樣本｜產業淨上漲占比",
                    "%",
                    days,
                    related,
                    False,
                )
            )
    out["rows"].sort(key=lambda r: (r["date"], r["market"] == "TWSE"), reverse=True)
    out["sample_rows"].sort(key=lambda r: r["date"], reverse=True)
    for venue in _LABELS:
        raw = [d for d in days if (d, venue) in official_by]
        pairs = [d for d in days if (d, venue) in sample_by]
        out["coverage"]["by_market"][venue] = {
            "official_dates_on_page": len(raw),
            "matched_dates_on_page": len(pairs),
            "official_first": raw[0] if raw else None,
            "official_last": raw[-1] if raw else None,
            "matched_first": pairs[0] if pairs else None,
            "matched_last": pairs[-1] if pairs else None,
        }
    if out["rows"] or out["heatmaps"]:
        out["status"] = "verified"


def _source_heads(root):
    tokens = []
    for name in (_TSE, "tpex_daily_ohlcv", _OTC, *(x[0] for x in _DIMS.values())):
        logical = root / f"{name}.parquet"
        for p in (
            logical,
            logical.with_name(logical.name + ".source.json"),
            logical.with_name(logical.name + ".manifest.json"),
        ):
            if p.is_symlink():
                raise ValueError("redirected dataset head")
            try:
                tokens.append(macro._stat(p))
            except FileNotFoundError:
                tokens.append(None)
    return tokens


def _registered_root(repo):
    base = Path(repo).resolve(strict=True)
    root = base / "data_tw_public"
    if root.is_symlink():
        physical = base / "service_data/stockagent-live/data_tw_public"
        if root.resolve(strict=True) != physical:
            raise ValueError("unregistered market archive root")
        return physical
    return root


def build_market_breadth(
    repo: Path,
    *,
    asof: str,
    start: str | None = None,
    end: str | None = None,
    now: datetime,
    cursor: str | None = None,
    limit: int = 120,
    owner: bool = False,
):
    """Native dates in pages, with the acquisition cutoff and generations pinned across pages."""
    selected = _iso(asof)
    requested_end = _iso(end) if end else selected
    floor = _iso(start) if start else None
    if (
        now.utcoffset() is None
        or selected > now.astimezone(_TW).date()
        or requested_end > selected
        or floor
        and floor > requested_end
        or type(limit) is not int
        or not 1 <= limit <= 366
    ):
        raise ValueError("invalid breadth selection")
    cutoff = min(now.astimezone(_TW), datetime.combine(selected, time.max, _TW))
    upper = requested_end
    expected = None
    if cursor:
        if not isinstance(cursor, str) or len(cursor) > 150:
            raise ValueError("invalid breadth cursor")
        token = cursor.split("~")
        if (
            len(token) != 5
            or token[:2] != ["b1", asof]
            or not re.fullmatch(r"[a-f0-9]{24}", token[4])
        ):
            raise ValueError("wrong breadth cursor scope")
        upper = _iso(token[2])
        previous = macro._clock(token[3])
        expected = token[4]
        if (
            previous is None
            or previous > cutoff
            or previous.date() != selected
            or upper > requested_end
        ):
            raise ValueError("invalid breadth clock")
        cutoff = previous
    out = _section()
    out.update(as_of_date=asof, observed_at=cutoff.isoformat())
    if owner is not True:
        out["status"] = "restricted"
        return out
    from .tw_research_snapshot import verified_research_snapshot
    from polars.exceptions import PolarsError

    errors = (OSError, ValueError, TypeError, KeyError, PolarsError)
    try:
        root = _registered_root(repo)
    except errors:
        out["status"] = "unavailable"
        out["coverage"]["limitations"] = ["unregistered_market_source_root"]
        return out
    jpath = root / "state/journals" / f"{_TSE}.jsonl"
    journal = {}
    jsig = None
    missing = []
    try:
        heads = _source_heads(root)
    except errors:
        out["status"] = "unavailable"
        out["coverage"]["limitations"] = ["unverified_source_head"]
        return out
    try:
        jsig = macro._stat(jpath)
        journal = _receipts(jpath, jsig)
    except errors:
        missing.append("twse_report_receipts_unavailable")
    # Separate availability of the company source from the headline reports.
    # An upstream gap on one venue is not a reason to hide the other's counts.
    try:
        with ExitStack() as stack:
            otc = {}
            try:
                ot = stack.enter_context(verified_research_snapshot(root / f"{_OTC}.parquet"))
                otc = _tpex_rows(root, ot, cutoff)
            except errors:
                missing.append("tpex_market_summary_unavailable")
            profiles = {}
            company_days = set()
            for venue, (name, *_) in _DIMS.items():
                try:
                    ps = stack.enter_context(verified_research_snapshot(root / f"{name}.parquet"))
                    frame = _profile_frame(ps, venue, cutoff)
                    pdates = {
                        r[0]
                        for r in frame.select("d").unique().collect().iter_rows()
                        if r[0]
                    }
                    profiles[venue] = (frame, pdates)
                    company_days.update(pdates)
                except errors:
                    missing.append(venue + "_dated_company_list_unavailable")
            # Broad archive inventories can include native days or revisions
            # knowable only *after* this as-of; do not leak those via coverage.
            journal_dates = {
                d
                for d, versions in journal.items()
                if d <= asof and any(r[0] <= cutoff for r in versions)
            }
            all_dates = sorted(journal_dates | set(otc) | company_days)
            if not all_dates:
                out["status"] = "unavailable" if missing else "not_observed"
                out["coverage"]["limitations"] = missing
                return out
            out["coverage"].update(source_start=all_dates[0], source_end=all_dates[-1])
            candidates = [
                d
                for d in all_dates
                if d <= upper.isoformat() and (floor is None or d >= floor.isoformat())
            ]
            days = candidates[-limit:]
            official = {}
            matched = {}
            sector = []
            industry = []
            for d in days:
                if d in journal:
                    row, rotation, reason = _twse(root, d, journal[d], cutoff)
                    sector.extend(rotation)
                    if row:
                        official[d, "TWSE"] = row
                    if reason:
                        out["gaps"].append(
                            {"date": d, "market": "TWSE", "reason": reason}
                        )
                if d in otc:
                    if otc[d]:
                        official[d, "TPEx"] = otc[d]
                    else:
                        out["gaps"].append(
                            {
                                "date": d,
                                "market": "TPEx",
                                "reason": "inconsistent_official_counts",
                            }
                        )
            for venue, (frame, pdates) in profiles.items():
                source_days = set(days).intersection(pdates)
                if not source_days:
                    continue
                # Roster changes compare the immediately preceding observed
                # roster *for this venue*, not yesterday's other exchange.
                previous = max(
                    (d for d in pdates if d < min(source_days)), default=None
                )
                if previous:
                    source_days.add(previous)
                quote_name = _TSE if venue == "TWSE" else "tpex_daily_ohlcv"
                try:
                    qs = stack.enter_context(
                        verified_research_snapshot(root / f"{quote_name}.parquet")
                    )
                    boards, groups = _cohort(
                        frame, qs, venue, cutoff, sorted(source_days)
                    )
                    matched.update(
                        {(d, venue): x for d, x in boards.items() if d in days}
                    )
                    industry.extend(groups)
                except errors:
                    missing.append(venue + "_dated_sample_unavailable")
            if jsig is not None and jsig != macro._stat(jpath):
                raise ValueError("raw journal changed")
            # The bounded read depends on quote data only where a dated roster
            # exists. Bind the *global source identities* below instead of page
            # membership, so that crossing the first available roster is valid.
            if _registered_root(repo) != root or _source_heads(root) != heads:
                raise ValueError("breadth source pointer changed")
            rev = hashlib.sha256(
                repr((str(root), asof, start, end, heads, jsig)).encode()
            ).hexdigest()[:24]
            if expected and expected != rev:
                changed = _section()
                changed.update(
                    status="source_changed",
                    as_of_date=asof,
                    observed_at=cutoff.isoformat(),
                )
                return changed
            out["source_revision"] = rev
            if days:
                out["coverage"].update(
                    page_start=days[0],
                    page_end=days[-1],
                    candidate_date_count=len(days),
                )
                if len(candidates) > limit:
                    out["next_cursor"] = "~".join(
                        ("b1", asof, candidates[-limit - 1], cutoff.isoformat(), rev)
                    )
            visible = (
                set(d for (d, _) in official)
                | set(d for (d, _) in matched)
                | {r["date"] for r in sector}
            )
            _assemble(
                out,
                official,
                matched,
                sector,
                industry,
                [d for d in days if d in visible],
            )
            out["coverage"]["limitations"] = missing
    except errors:
        out = _section()
        out.update(
            as_of_date=asof, observed_at=cutoff.isoformat(), status="source_changed"
        )
    return out
