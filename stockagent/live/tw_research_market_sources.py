"""Read-only, paged owner research. No acquisition, order, provider or ledger writes.

The audience is a server decision, never a query parameter. A capture, a
market observation, a scheduled event and a calibrated model sensitivity
do not share a clock. A missing release or provider field is not zero.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
from collections import defaultdict
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit

from stockagent.live import tw_research_macro as macro


CONTRACT = "tw_owner_market_sources_v1"
SECTIONS = {
    "calendar": (
        "交易行事曆",
        "TWSE 開休市公告；非完整營業日曆",
        "臺灣證券交易所",
        "https://www.twse.com.tw/zh/trading/holiday.html",
    ),
    "news": (
        "市場新聞",
        "來源新聞標題及個股關聯；不提供內文",
        "FinMind／原媒體",
        "https://finmindtrade.com/",
    ),
    "institutions": (
        "上市三大法人",
        "TWSE T86 報表標的買賣超加總；非金額、非上市櫃合計",
        "臺灣證券交易所",
        "https://www.twse.com.tw/zh/trading/foreign/t86.html",
    ),
    "sectors": (
        "上市類股",
        "價格類指數收盤點數；非報酬指數，各類可能重疊",
        "臺灣證券交易所",
        "https://www.twse.com.tw/zh/trading/historical/mi-index.html",
    ),
    "macro": (
        "總體經濟",
        "日、月、季各自的原始觀測期間與取得版本",
        "中央銀行、主計總處、財政部",
        "https://data.gov.tw/",
    ),
    "futures_night": (
        "期貨夜盤",
        "所選商品最近掛牌月的盤後最後成交；屬交易所交易日，非連續轉倉報酬",
        "臺灣期貨交易所",
        "https://www.taifex.com.tw/cht/3/futDailyMarketReport",
    ),
    "global_indices": (
        "海外主要指數",
        "各市場當地日期的日收盤點數；不是即時跨市場報價",
        "OpenBB／Yahoo Finance",
        "https://finance.yahoo.com/markets/world-indices/",
    ),
    "greeks": (
        "選擇權敏感度",
        "逐筆模型跨式 Delta、期交所逐契約 Delta 取得快照分開呈現",
        "模型校準／臺灣期貨交易所",
        None,
    ),
}
_GLOBAL = {
    "^GSPC": "標普 500",
    "^DJI": "道瓊工業",
    "^IXIC": "那斯達克綜合",
    "^SOX": "費城半導體",
    "^N225": "日經 225",
    "^HSI": "恒生",
    "^STOXX50E": "歐元區 STOXX 50",
    "^FTSE": "FTSE 100",
    "^GDAXI": "德國 DAX",
    "^VIX": "Cboe VIX",
}
_T86 = {
    "institution_total": ("三大法人合計", "三大法人買賣超股數"),
    "institution_trust": ("投信", "投信買賣超股數"),
    "institution_dealer": ("自營商", "自營商買賣超股數"),
    "institution_foreign": (
        "外陸資（不含外資自營商）",
        "外陸資買賣超股數(不含外資自營商)",
    ),
}
_DAY = timedelta(days=1)
_SHA = re.compile(r"[a-f0-9]{64}")


def _iso(s):
    if not isinstance(s, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", s):
        raise ValueError("expected ISO date")
    return date.fromisoformat(s)


def _num(raw):
    try:
        v = float(raw)
        return v if math.isfinite(v) else None
    except (ValueError, TypeError, OverflowError):
        return None


def _doc(path, size=128 * 1024):
    sig = macro._stat(path)
    if path.is_symlink() or sig[2] > size:
        raise ValueError("invalid source document")
    data = _read_doc(path, sig)
    if sig != macro._stat(path):
        raise ValueError("source document changed")
    return data


@lru_cache(maxsize=128)
def _read_doc(path, signature):
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict) or macro._stat(path) != signature:
        raise ValueError("invalid source document")
    return value


def _shell(key):
    label, grain, source, url = SECTIONS[key]
    return {
        "key": key,
        "label": label,
        "access": "owner_only",
        "grain": grain,
        "source_label": source,
        "source_url": url,
        "status": "not_observed",
        "note": "",
        "rows": [],
        "series": [],
        "next_cursor": None,
        "coverage": {
            "source_start": None,
            "source_end": None,
            "page_start": None,
            "page_end": None,
            "complete": False,
            "basis": "",
        },
    }


def _token(key, day, *fields):
    return "~".join(("v1", key, day, *(str(x) for x in fields)))


def _delta_interval(start, end):
    return hashlib.blake2s(f"{start or ''}~{end}".encode(), digest_size=12).hexdigest()


def _window(
    source,
    start,
    upper,
    days,
    result,
    *,
    bounds=None,
    basis="檔案日期外框，非逐日完整性證明",
):
    from stockagent.live.public_daily_quotes import _date_row_group_bounds

    if bounds is None:
        spans = [_date_row_group_bounds(m) for m in source.member_footers]
        if any(s is None for s in spans):
            # Some official files have absent date stats. Query only the date
            # column, never invent an interval from the host file timestamp.
            import polars as pl

            a, b = (
                source.scan()
                .select(
                    pl.col("date").min().cast(pl.String).alias("a"),
                    pl.col("date").max().cast(pl.String).alias("b"),
                )
                .collect()
                .row(0)
            )
            bounds = (a, b) if a and b else None
        else:
            spans = [p for s in spans for p in s]
            bounds = (
                (min(x[0] for x in spans), max(x[1] for x in spans)) if spans else None
            )
    if not bounds:
        return None
    floor, ceiling = map(_iso, bounds)
    hi = min(upper, ceiling)
    lo = max(hi - timedelta(days=days - 1), floor, start or floor)
    result["coverage"].update(
        source_start=floor.isoformat(), source_end=ceiling.isoformat(), basis=basis
    )
    if hi < lo:
        return None
    result["coverage"].update(page_start=lo.isoformat(), page_end=hi.isoformat())
    return (
        lo.isoformat(),
        hi.isoformat(),
        (lo - _DAY).isoformat() if lo > max(start or floor, floor) else None,
    )


def _points_out(points, result):
    result["series"] = [
        {
            "key": k,
            "label": label,
            "unit": unit,
            "series": sorted(vals, key=lambda p: p["date"]),
        }
        for (k, label, unit), vals in sorted(points.items())
        if vals
    ]


def _point(d, v, at, **extra):
    return {"date": d, "period": d, "value": v, "observed_at": at, **extra}


def _selected_dates(src, lo, hi):
    import polars as pl

    return src.scan().filter(
        pl.col("date").cast(pl.String).is_between(pl.lit(lo), pl.lit(hi))
    )


def _valid_clock(column, cutoff):
    import polars as pl

    # Do not turn a naive timestamp into a timezone-aware receipt by accident.
    raw = pl.col(column).cast(pl.String)
    at = raw.str.to_datetime(format="%+", time_zone="UTC", strict=False)
    return raw.str.contains(r"(?:Z|[+-][0-9]{2}:[0-9]{2})$") & (
        at <= cutoff.astimezone(timezone.utc)
    ), at


def _cash(root, key, result, cutoff, start, upper, limit, parts):
    import polars as pl
    from .tw_research_snapshot import verified_research_snapshot

    sector = key == "sectors"
    dataset, path = (
        ("twse_market_index", "afterTrading/MI_INDEX")
        if sector
        else ("twse_institutional_trades", "fund/T86")
    )
    with verified_research_snapshot(root / "data_tw_public" / f"{dataset}.parquet") as src:
        bounds = _window(src, start, upper, limit, result)
        if not bounds:
            return
        lo, hi, previous = bounds
        f = _selected_dates(src, lo, hi)
        clock, at = _valid_clock("_downloaded_at_utc", cutoff)
        url = pl.col("_url")
        close = (
            pl.col("date").cast(pl.String) + pl.lit("T13:30:00+08:00")
        ).str.to_datetime(format="%+", time_zone="UTC", strict=False)
        f = f.filter(
            (pl.col("_source") == "TWSE")
            & (pl.col("_dataset") == dataset)
            & clock
            & (at >= close)
            & url.str.contains(
                r"^https://(?:www|wwwc)\.twse\.com\.tw/rwd/zh/" + path + r"\?"
            )
            & (
                url.str.extract(r"[?&]date=([0-9]{8})(?:&|$)", 1)
                == pl.col("date").cast(pl.String).str.replace_all("-", "")
            )
        ).with_columns(at.alias("_at"), pl.col("date").cast(pl.String).alias("d"))
        points = defaultdict(list)
        if sector:
            f = f.filter(pl.col("指數").str.contains(r"類指數$")).with_columns(
                pl.col("收盤指數")
                .cast(pl.String)
                .str.replace_all(",", "")
                .cast(pl.Float64, strict=False)
                .alias("v")
            )
            g = (
                f.filter(pl.col("_at") == pl.col("_at").max().over("d", "指數"))
                .group_by("d", "指數")
                .agg(
                    pl.col("v").n_unique().alias("n"),
                    pl.col("v").first(),
                    pl.col("_at").first(),
                )
                .filter(
                    (pl.col("n") == 1) & (pl.col("v") > 0) & pl.col("v").is_finite()
                )
            )
            for d, name, _, v, stamp in g.collect().iter_rows():
                skey = "sector_" + hashlib.sha256(name.encode()).hexdigest()[:12]
                points[skey, name, "點"].append(_point(d, v, stamp.isoformat()))
        else:
            cols = {
                k: (label, col)
                for k, (label, col) in _T86.items()
                if col in src.schema.names
            }
            # Select one complete report vintage per day. Never sum repeat captures,
            # blend old symbols into a new release or silently sum a missing cell as 0.
            f = f.filter(pl.col("_at") == pl.col("_at").max().over("d")).with_columns(
                *(
                    pl.col(col)
                    .cast(pl.String)
                    .str.replace_all(",", "")
                    .cast(pl.Int64, strict=False)
                    .alias(k)
                    for k, (_, col) in cols.items()
                )
            )
            f = f.group_by("d", "證券代號").agg(
                pl.col("_at").first(),
                *(
                    pl.when(pl.col(k).n_unique() == 1)
                    .then(pl.col(k).first())
                    .otherwise(None)
                    .alias(k)
                    for k in cols
                ),
            )
            f = f.group_by("d").agg(
                pl.col("_at").first(),
                pl.len().alias("symbols"),
                *(
                    (
                        pl.when(pl.col(k).is_not_null().all())
                        .then(pl.col(k).sum())
                        .otherwise(None)
                    ).alias(k)
                    for k in cols
                ),
            )
            for row in f.collect().iter_rows(named=True):
                for k, (label, _) in cols.items():
                    if row[k] is not None:
                        points[k, label, "股"].append(
                            _point(
                                row["d"],
                                row[k],
                                row["_at"].isoformat(),
                                symbol_count=row["symbols"],
                            )
                        )
        _points_out(points, result)
    if previous:
        result["next_cursor"] = _token(key, cutoff.date().isoformat(), previous)


def _vintage_events(root, result, cutoff, start, upper, limit, parts):
    """A scheduled event can pre-date or post-date its publication."""
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.live.market_status import _parse_roc_calendar_date

    dataset = "twse_api_holidayschedule_holidayschedule"
    with ParquetSource(root / "data_tw_public" / f"{dataset}.parquet") as src:
        fields = [
            "Date",
            "Name",
            "Description",
            "_source",
            "_dataset",
            "_url",
            "_downloaded_at_utc",
        ]
        events = {}
        for raw, name, desc, srcname, dset, url, clock in (
            src.scan().select(*fields).collect().iter_rows()
        ):
            at = macro._clock(clock)
            d = (
                _parse_roc_calendar_date(raw)
                if re.fullmatch(r"[0-9]{7}", str(raw))
                else None
            )
            if not (
                d
                and at
                and at <= cutoff
                and dset == dataset
                and srcname == "TWSE OpenAPI"
                and url
                == "https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule"
                and isinstance(name, str)
            ):
                continue
            # The source is an annual schedule: a newer capture for this year
            # replaces older entries (holidays can be changed or withdrawn).
            per_year = events.setdefault(d.year, {})
            per_year.setdefault(at, set()).add(
                (d.isoformat(), name[:160], str(desc or "")[:200])
            )
    records = sorted(
        (d, n, t, at)
        for vintages in events.values()
        for at in [max(vintages)]
        for d, n, t in vintages[at]
    )
    if not records:
        return
    result["coverage"].update(
        source_start=records[0][0],
        source_end=records[-1][0],
        basis="選日已收錄的各年度最新公告，未列不代表開市；含已知未來事件",
    )

    def dto(row):
        d, n, t, at = row
        return {"date": d, "label": n, "detail": t, "observed_at": at.isoformat()}

    upper_s = upper.isoformat()
    page = [
        r
        for r in records
        if r[0] <= upper_s and (start is None or r[0] >= start.isoformat())
    ]
    days = sorted({r[0] for r in page}, reverse=True)
    admitted = set(days[:limit])
    result["rows"] = [dto(r) for r in reversed(page) if r[0] in admitted]
    if admitted:
        result["coverage"].update(page_start=min(admitted), page_end=max(admitted))
    if len(days) > limit:
        result["next_cursor"] = _token(
            "calendar", cutoff.date().isoformat(), days[limit]
        )
    result["upcoming"] = [dto(r) for r in records if r[0] > cutoff.date().isoformat()][
        :12
    ]


def _finmind_capture(base, dataset, partition, cutoff):
    """Pin the actual accepted vintage, including earlier intraday receipts if required."""
    from stockagent.data.partitioned_parquet import ParquetSource

    pointer = base / "receipts" / dataset / "all" / f"{partition}.json"
    cur = _doc(pointer)

    def eligible(r):
        at = macro._clock(r.get("fetched_at_utc"))
        return (
            at
            if at
            and at <= cutoff
            and r.get("dataset") == dataset
            and r.get("data_id") == ""
            and r.get("partition") == partition
            and r.get("status") == "complete"
            else None
        )

    at = eligible(cur)
    if not at:
        history = base / "receipt_history" / dataset / "all" / partition
        eligible_rows = []
        for f in history.glob("*.json"):
            if not _SHA.fullmatch(f.stem):
                continue
            r = _doc(f)
            if (t := eligible(r)) is not None:
                eligible_rows.append((t, r))
        if not eligible_rows:
            return None
        at = max(t for t, _ in eligible_rows)
        versions = [r for t, r in eligible_rows if t == at]
        if len({r.get("sha256") for r in versions}) != 1:
            raise ValueError("ambiguous retained provider receipt")
        cur = versions[0]
    rel, sha = cur.get("parquet_path"), cur.get("sha256")
    if not isinstance(rel, str) or not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise ValueError("invalid data receipt")
    prefix = f"parquet/{dataset}/all/{partition}/"
    if not rel.startswith(prefix) or not re.fullmatch(
        r"(?:[a-f0-9]{64}\.parquet|history\.parquet\.manifest\.json\.parts/generation_[a-f0-9]{64}\.json)",
        rel[len(prefix) :],
    ):
        raise ValueError("invalid data path")
    path = base / rel
    if path.resolve(strict=True) != base.resolve(strict=True) / rel:
        raise ValueError("redirected provider object")
    src = ParquetSource(path)
    if src.byte_sha256 is not None:
        actual = src.byte_sha256
    else:
        with path.open("rb") as f:
            actual = hashlib.file_digest(f, "sha256").hexdigest()
    if actual != sha or src.rows != cur.get("rows"):
        raise ValueError("provider receipt differs from object")
    return src, at, sha


def _news(root, result, cutoff, start, upper, limit, parts):
    base = root / "data_finmind/complement"
    dataset = "TaiwanStockNews"
    names = _partition_days(base, dataset)
    floor = start.isoformat() if start else ""
    if not names:
        return
    result["coverage"].update(
        source_start=names[-1],
        source_end=names[0],
        basis="下載器有資料的完成分區外框；不是每日或各媒體完整性證明",
    )
    names = [n for n in names if floor <= n <= upper.isoformat()]
    offset, expect = (int(parts[1]), parts[2]) if len(parts) > 1 else (0, None)
    for idx, d in enumerate(names[:6]):  # sparse periods also retain a continuation
        cap = _finmind_capture(base, dataset, d, cutoff)
        if cap is None:
            if idx == 0 and expect:
                raise ValueError("news vintage changed")
            continue
        source, at, sha = cap
        if idx == 0 and expect and sha != expect:
            raise ValueError("news vintage changed")
        with source:
            headline = {}
            for raw, symbol, link, publisher, title in (
                source.scan()
                .select("date", "stock_id", "link", "source", "title")
                .collect()
                .iter_rows()
            ):
                if not (
                    isinstance(title, str)
                    and title.strip()
                    and isinstance(raw, str)
                    and raw[:10] == d
                ):
                    continue
                try:
                    datetime.fromisoformat(
                        raw
                    )  # Source's local string, not the receipt time.
                except ValueError:
                    continue
                text = title.strip()[:320]
                origin = str(publisher or "")[:100]
                href = _https(link)
                key = (raw, href, origin, text)
                symbols = headline.setdefault(key, set())
                if re.fullmatch(r"[0-9]{4,6}[A-Z]?", str(symbol or "")):
                    symbols.add(str(symbol))
            entries = sorted(headline, reverse=True)
            begin = offset if idx == 0 else 0
            if begin > len(entries):
                raise ValueError("invalid news offset")
            for raw, href, origin, title in entries[
                begin : begin + limit - len(result["rows"])
            ]:
                result["rows"].append(
                    {
                        "date": d,
                        "source_time": raw,
                        "label": title,
                        "publisher": origin,
                        "url": href or None,
                        "symbols": sorted(headline[raw, href, origin, title]),
                        "observed_at": at.isoformat(),
                    }
                )
                begin += 1
        if len(result["rows"]) == limit:
            if begin < len(entries):
                result["next_cursor"] = _token(
                    "news", cutoff.date().isoformat(), d, begin, sha
                )
            elif idx + 1 < len(names):
                result["next_cursor"] = _token(
                    "news", cutoff.date().isoformat(), names[idx + 1]
                )
            break
    else:
        if len(names) > 6:
            result["next_cursor"] = _token("news", cutoff.date().isoformat(), names[6])
    if result["rows"]:
        result["coverage"].update(
            page_start=result["rows"][-1]["date"], page_end=result["rows"][0]["date"]
        )


def _checkpointed_queue_generation(path):
    if path.is_symlink() or not path.is_file():
        return None
    for suffix in ('-wal', '-journal'):
        sidecar = path.with_name(path.name + suffix)
        try:
            if sidecar.is_symlink() or sidecar.stat().st_size:
                return None
        except FileNotFoundError:
            pass
    return macro._stat(path)


def _partition_days(root, dataset):
    path = root / "queue.sqlite3"
    uri = path.resolve().as_uri() + "?mode=ro"

    def read(connection_uri):
        con = sqlite3.connect(connection_uri, uri=True, timeout=0.3)
        try:
            con.execute("pragma query_only=ON")
            rows = con.execute(
                "select partition from tasks where dataset=? and data_id='' and kind='market_day' "
                "and state='complete' and rows>0 order by partition desc", (dataset,))
            return [p for (p,) in rows if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", p)]
        finally:
            con.close()

    try:
        return read(uri)
    except sqlite3.OperationalError as error:
        if (getattr(error, 'sqlite_errorcode', 0) & 255) not in (sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_READONLY):
            raise
        # A read-only mount cannot recreate missing WAL control files after
        # the last writer closes. A fully checkpointed, unchanged generation
        # can answer this one query without creating sidecars.
        generation = _checkpointed_queue_generation(path)
        if generation is None:
            raise
        days = read(uri + "&immutable=1")
        if _checkpointed_queue_generation(path) != generation:
            raise sqlite3.OperationalError('FinMind queue changed during read-only partition lookup') from error
        return days


def _https(raw):
    if (
        not isinstance(raw, str)
        or len(raw) > 2048
        or any(c.isspace() or ord(c) < 32 or c == "\\" for c in raw)
    ):
        return ""
    try:
        u = urlsplit(raw)
        h = u.hostname or ""
        if (
            u.scheme == "https"
            and u.username is None
            and u.password is None
            and u.port in (None, 443)
            and re.fullmatch(r"(?:[a-z0-9-]+\.)+[a-z]{2,}", h)
            and not h.endswith((".local", ".localhost", ".internal"))
        ):
            return raw
    except ValueError:
        pass
    return ""


def _macro_history(root, result, cutoff, start, upper, limit, parts):
    series = macro.build_macro_observations(
        root / "data_tw_public",
        day=cutoff.date().isoformat(),
        now=cutoff,
        # Retain the full source envelope available *at the evidence cutoff*.
        # Only the observations on the page use the requested start/end.
        start=None,
        full_history=True,
    )
    dates = sorted({p["date"] for s in series for p in s["series"]})
    if not dates:
        result["status"] = (
            "unavailable"
            if all(s["status"] == "unavailable" for s in series)
            else "not_observed"
        )
    result["coverage"].update(
        source_start=dates[0] if dates else None,
        source_end=dates[-1] if dates else None,
        basis="具原生觀測期及取得時鐘的官方序列，起訖及頻率各自不同",
    )
    candidates = [
        d
        for d in dates
        if d <= upper.isoformat() and (not start or d >= start.isoformat())
    ]
    chosen = set(candidates[-limit:])
    for s in series:
        page = [p for p in s["series"] if p["date"] in chosen]
        result["series"].append(
            {
                **s,
                "series": page,
                "source_status": s["status"],
                "status": s["status"]
                if page or s["status"] != "verified"
                else "not_observed",
                "source_start": s["series"][0]["date"] if s["series"] else None,
                "source_end": s["series"][-1]["date"] if s["series"] else None,
            }
        )
    if chosen:
        result["coverage"].update(page_start=min(chosen), page_end=max(chosen))
    if len(candidates) > limit:
        result["next_cursor"] = _token(
            "macro", cutoff.date().isoformat(), candidates[-limit - 1]
        )


def _night(root, result, cutoff, start, upper, limit, parts, today, selection):
    import polars as pl
    from .tw_research_snapshot import verified_research_snapshot

    current_view = cutoff.date() == today
    chosen = selection or "TX"
    folder = root / "data_tw_index_futures"
    path = (
        folder / "all_futures_daily_sessions.parquet"
        if current_view
        else root / "data_tw_public" / "taifex_daily_futures.parquet"
    )
    pts = defaultdict(list)
    with verified_research_snapshot(path) as src:
        if current_view:
            manifest = _doc(folder / "manifest.json", 8 * 1024 * 1024)
            receipt = manifest.get("all_futures_daily", {})
            if (
                not isinstance(receipt, dict)
                or receipt.get("sha256") != src.byte_sha256
                or not src.byte_sha256
                or receipt.get("session_policy") != "source_sessions_separate"
            ):
                raise ValueError("futures source generation does not match its receipt")
            f = (
                src.scan()
                .filter(
                    pl.col("product").str.contains(r"^[A-Z0-9]{2,6}$")
                    & (pl.col("session") == "盤後")
                    & pl.col("session_reported")
                    & (pl.col("series_type") == "monthly")
                    & pl.col("contract").cast(pl.String).str.contains(r"^[0-9]{6}$")
                    & pl.col("source_sha256")
                    .cast(pl.String)
                    .str.contains(r"^[a-f0-9]{64}$")
                )
                .select(
                    "product",
                    pl.col("date").cast(pl.String).alias("d"),
                    pl.col("contract").cast(pl.String).alias("contract"),
                    pl.col("close").cast(pl.Float64, strict=False),
                    pl.col("volume").cast(pl.Int64, strict=False),
                    pl.lit(None, dtype=pl.String).alias("at"),
                )
            )
            result["note"] = (
                "歷史合約保留原檔摘要，但未逐筆保存取得時鐘；為今天所見檔案的事後歷史，不代表當時可知。"
            )
        else:
            raw_clock, at = _valid_clock("_downloaded_at_utc", cutoff)
            # The optional daily CSV archive has a different schema and no
            # equivalent clock. Do not blend it into an as-known-at view.
            f = (
                src.scan()
                .filter(
                    (pl.col("_dataset") == "taifex_daily_futures")
                    & (pl.col("_source") == "TAIFEX OpenAPI")
                    & (
                        pl.col("_url")
                        == "https://openapi.taifex.com.tw/v1/DailyMarketReportFut"
                    )
                    & raw_clock
                    & (pl.col("TradingSession") == "盤後")
                    & pl.col("Contract").str.contains(r"^[A-Z0-9]{2,6}$")
                    & pl.col("ContractMonth(Week)").str.contains(r"^[0-9]{6}$")
                )
                .select(
                    pl.col("Contract").alias("product"),
                    pl.col("Date")
                    .str.strptime(pl.Date, format="%Y%m%d", strict=False)
                    .cast(pl.String)
                    .alias("d"),
                    pl.col("ContractMonth(Week)").alias("contract"),
                    pl.col("Last").cast(pl.Float64, strict=False).alias("close"),
                    pl.col("Volume").cast(pl.Int64, strict=False).alias("volume"),
                    at.dt.to_string("%+").alias("at"),
                )
                .filter(pl.col("d").is_not_null())
            )
            f = f.filter(
                pl.col("at") == pl.col("at").max().over("d", "product", "contract")
            )
            result["note"] = (
                "所選日只讀當時已收錄、具取得時鐘的期交所原始日報；不是現股盤中價。"
            )
        f = f.filter(
            pl.col("contract") >= pl.col("d").str.slice(0, 7).str.replace("-", "")
        )
        inventory = {
            code: (low, high)
            for code, low, high in f.group_by("product")
            .agg(pl.col("d").min().alias("a"), pl.col("d").max().alias("b"))
            .collect()
            .iter_rows()
        }
        names = {"TX": "臺指期", "MTX": "小型臺指期", "TMF": "微型臺指期"}
        # Display names are metadata, not permission to guess underlying tickers.
        catalog = root / "data_tw_futures/taifex_contract_codes.csv"
        try:
            from stockagent.live.training_backtest_day import _contract_names, _file_key

            details = catalog.with_suffix(".manifest.json")
            name_time = macro._clock(_doc(details).get("retrieved_at_utc"))
            if name_time is not None and name_time <= cutoff:
                names.update(
                    _contract_names(catalog, _file_key(catalog), _file_key(details))
                )
        except (OSError, ValueError):
            pass
        result["available_series"] = [
            {
                "key": code,
                "label": names.get(code, code),
                "source_start": bounds[0],
                "source_end": bounds[1],
                "featured": code == "TX",
            }
            for code, bounds in sorted(inventory.items())
        ]
        if chosen not in inventory:
            return
        bound = inventory[chosen]
        f = f.filter(pl.col("product") == chosen)
        title = names.get(chosen, chosen)
        w = _window(
            src,
            start,
            upper,
            limit,
            result,
            bounds=bound,
            basis=chosen + " 盤後月份合約中實際資料的交易日外框",
        )
        if not w:
            return
        lo, hi, next_date = w
        # Choose the front listed contract before testing price/volume. A
        # missing near contract must never be replaced with a liquid far one.
        f = f.filter(pl.col("d").is_between(pl.lit(lo), pl.lit(hi))).filter(
            pl.col("contract") == pl.col("contract").min().over("d")
        )
        f = (
            f.unique()
            .group_by("d")
            .agg(
                pl.len().alias("n"),
                *[pl.col(k).first() for k in ("contract", "close", "volume", "at")],
            )
        )
        for d, n, contract, close, vol, at_s in f.collect().iter_rows():
            if n != 1 or vol is None or vol < 0:
                continue
            if (
                vol > 0
                and _num(close) is not None
                and (chosen not in ("TX", "MTX", "TMF") or close > 0)
            ):
                pts[
                    chosen.lower() + "_front_night",
                    title + "｜夜盤近月最後成交",
                    "點" if chosen in ("TX", "MTX", "TMF") else "來源報價單位",
                ].append(_point(d, close, at_s, contract=contract))
            pts[
                chosen.lower() + "_front_night_volume", title + "｜夜盤近月成交量", "口"
            ].append(_point(d, vol, at_s, contract=contract))
        if next_date:
            result["next_cursor"] = _token(
                "futures_night", cutoff.date().isoformat(), next_date
            )
    _points_out(pts, result)


@lru_cache(maxsize=512)
def _index_query(raw):
    try:
        q = json.loads(raw)
        return (
            q.get("symbol")
            if isinstance(q, dict) and q.get("interval") == "1d"
            else None
        )
    except (TypeError, ValueError):
        return None


@lru_cache(maxsize=3)
def _index_catalog(files):
    import polars as pl

    rows = (
        pl.scan_parquet([str(p) for p, _ in files], glob=False)
        .filter(
            (pl.col("_openbb_endpoint") == "index.price.historical")
            & (pl.col("_provider") == "yfinance")
        )
        .select("_scope_key", "symbol", "_query_json", "_retrieved_at")
        .unique()
        .collect()
    )
    known = {}
    for scope, symbol, query, raw_at in rows.iter_rows():
        stamp = macro._clock(raw_at)
        if (
            stamp
            and isinstance(scope, str)
            and re.fullmatch(r"\^[A-Za-z0-9][A-Za-z0-9.=_-]{0,39}", scope)
            and (symbol is None or scope == str(symbol))
            and _index_query(query) == scope
        ):
            known[scope] = min(known.get(scope, stamp), stamp)
    if any(macro._stat(p) != sig for p, sig in files):
        raise ValueError("changed segment catalogue")
    return tuple(sorted(known.items()))


_INDEX_ENDPOINT = "index.price.historical"
_INDEX_VIEW = "openbb_l1_index_price_historical"
_SEGMENT = re.compile(r"segment-[a-f0-9]{24}(?:-r[1-9][0-9]*)?\.parquet")
_LITERAL = r"'(?:[^']|'')+'"


def _catalog_identity(db, report):
    # The producer checkpoints/replaces the query catalog. Never ignore a
    # live DuckDB WAL, and never open the collector SQLite DB as immutable.
    if db.is_symlink() or report.is_symlink() or os.path.lexists(str(db) + ".wal"):
        raise ValueError("not a closed published L1 generation")
    return macro._stat(db), macro._stat(report)


@lru_cache(maxsize=4)
def _published_index_segments(db, report, generation):
    """Read only DuckDB catalog metadata, not the stored view or untrusted SQL.

    Reproduce the publisher's signatures over the stored SQL and its exact
    ordered path list. Independently check the finished endpoint receipt and
    actual segment footer totals. Nothing can create WAL/SHM in the archive.
    """
    import duckdb
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from stockagent.live.public_daily_quotes import _date_row_group_bounds

    meta = _doc(report, 4 * 1024**2)
    rows = [
        r
        for r in meta.get("endpoint_status", [])
        if isinstance(r, dict) and r.get("endpoint") == _INDEX_ENDPOINT
    ]
    if (
        len(rows) != 1
        or meta.get("query_database") != str(db)
        or rows[0].get("query_view_state") != "published"
        or rows[0].get("view_name") != _INDEX_VIEW
    ):
        raise ValueError("missing published L1 endpoint receipt")
    try:
        with duckdb.connect(
            str(db),
            read_only=True,
            config={
                "enable_external_access": "false",
                "autoinstall_known_extensions": "false",
                "autoload_known_extensions": "false",
                "threads": "1",
            },
        ) as conn:
            if (
                conn.execute(
                    "select count(*) from duckdb_tables() where schema_name='main' and table_name='l1_catalog'"
                ).fetchone()[0]
                != 1
            ):
                raise ValueError("not a physical L1 catalog")
            facts = conn.execute(
                "select segment_count,rows,output_bytes,source_files,view_sql_signature,view_input_signature "
                "from main.l1_catalog where endpoint=? and view_name=? and query_state='published'",
                (_INDEX_ENDPOINT, _INDEX_VIEW),
            ).fetchall()
            views = conn.execute(
                "select sql from duckdb_views() where schema_name='main' and view_name=?",
                (_INDEX_VIEW,),
            ).fetchall()
    except duckdb.Error as exc:
        raise ValueError("unreadable published L1 catalog") from exc
    if len(facts) != 1 or len(views) != 1:
        raise ValueError("missing or ambiguous published L1 view")
    count, expected_rows, expected_bytes, files, sql_sha, input_sha = facts[0]
    final = rows[0]
    if (
        type(count) is not int
        or not 0 < count <= 512
        or (count, expected_rows, expected_bytes, files)
        != (
            final.get("active_segments"),
            final.get("compacted_rows"),
            final.get("output_bytes"),
            final.get("compacted_files"),
        )
    ):
        raise ValueError("L1 publication receipts disagree")
    sql = views[0][0]
    if (
        not isinstance(sql, str)
        or len(sql) > 512 * 1024
        or hashlib.sha256(sql.encode()).hexdigest() != sql_sha
    ):
        raise ValueError("unverified persisted L1 SQL")
    # This endpoint is the ordinary union-by-name reader. An arbitrary view,
    # wildcard, function, URL or excluded cohort is NOT an equivalent source.
    parsed = re.fullmatch(
        r"CREATE VIEW "
        + _INDEX_VIEW
        + r" AS SELECT \* FROM read_parquet\((?:main\.)?list_value\(("
        + _LITERAL
        + r"(?:, "
        + _LITERAL
        + r")*)\), \(union_by_name = (?:CAST\('t' AS BOOLEAN\)|true)\)\);",
        sql,
    )
    if not parsed:
        raise ValueError("unsupported published index view")
    paths = [Path(v[1:-1].replace("''", "'")) for v in re.findall(_LITERAL, parsed[1])]
    if len(paths) != count or len(set(paths)) != count:
        raise ValueError("invalid L1 segment set")
    segment_root = (db.parent / "compact_l1/index/price/historical/segments").resolve(
        strict=True
    )
    inputs = hashlib.sha256()
    records = []
    sigs = []
    for p in paths:
        buf = os.fspath(p).encode()
        inputs.update(len(buf).to_bytes(8, "little"))
        inputs.update(buf)
        if (
            not _SEGMENT.fullmatch(p.name)
            or p != segment_root / p.name
            or p.resolve(strict=True) != p
            or p.is_symlink()
        ):
            raise ValueError("redirected or invalid L1 segment")
        before = macro._stat(p)
        with pq.ParquetFile(p) as pf:
            n = pf.metadata.num_rows
            bounds = _date_row_group_bounds(pf.metadata)
            if bounds:
                low, high = min(b[0] for b in bounds), max(b[1] for b in bounds)
            else:
                span = pc.min_max(pf.read(columns=["date"]).column("date")).as_py()
                low, high = str(span["min"]), str(span["max"])
        if _iso(low) > _iso(high) or macro._stat(p) != before:
            raise ValueError("invalid segment bounds or generation")
        records.append((str(p), before[2], n, low, high, input_sha))
        sigs.append((p, before))
    if (
        inputs.hexdigest() != input_sha
        or sum(r[1] for r in records) != expected_bytes
        or sum(r[2] for r in records) != expected_rows
        or _catalog_identity(db, report) != generation
    ):
        raise ValueError("published segment inputs or totals changed")
    return tuple(records), tuple(sigs)


@contextmanager
def _index_segment_inventory(base):
    db = (base / "openbb_l1.duckdb").absolute()
    report = base / "_state/l1_compaction_latest.json"
    if os.path.lexists(db) or os.path.lexists(report):
        generation = _catalog_identity(db, report)
        records, sigs = _published_index_segments(db, report, generation)

        def current():
            if _catalog_identity(db, report) != generation or any(
                macro._stat(p) != s for p, s in sigs
            ):
                raise ValueError("L1 publication changed during read")
            return records

        current()
        yield current
        current()
        return
    # An old layout with no query publication at all can still use the
    # original owner's live manifest if ordinary SQLite read-only locking
    # works. A missing, corrupt or withdrawn published catalog cannot fall
    # back to this mutable database or an inventory glob.
    legacy = base / "_state/openbb_archive.sqlite3"
    conn = sqlite3.connect(
        legacy.resolve(strict=True).as_uri() + "?mode=ro", uri=True, timeout=0.3
    )
    try:
        conn.execute("pragma query_only=ON")

        def current():
            return conn.execute(
                "select output_path,output_bytes,output_rows,min_date,max_date,source_signature "
                "from l1_compaction_segments where endpoint=? and status='success' order by output_path",
                (_INDEX_ENDPOINT,),
            ).fetchall()

        yield current
    finally:
        conn.close()


def _global_rows(root, result, cutoff, start, upper, limit, parts, selection):
    import polars as pl
    import pyarrow.parquet as pq

    base = root / "data_openBB"
    segment_root = base / "compact_l1/index/price/historical/segments"
    with _index_segment_inventory(base) as segments:
        records = segments()
        if not records:
            return
        if len(records) > 512:
            raise ValueError("unexpected segment inventory")
        sigs = {}
        for raw, bytes_, rows, low, high, identity in records:
            p = Path(raw)
            if (
                not _SEGMENT.fullmatch(p.name)
                or p.resolve(strict=True) != segment_root.resolve(strict=True) / p.name
                or p.is_symlink()
            ):
                raise ValueError("invalid compact segment")
            sigs[p] = macro._stat(p)
            if (
                not identity
                or sigs[p][2] != bytes_
                or pq.read_metadata(p).num_rows != rows
            ):
                raise ValueError("compact segment receipt mismatch")
        known = {
            sym for sym, stamp in _index_catalog(tuple(sigs.items())) if stamp <= cutoff
        }
        result["available_series"] = [
            {"key": s, "label": _GLOBAL.get(s, s), "featured": s in _GLOBAL}
            for s in sorted(known)
        ]
        result["note"] = (
            "預設顯示十個精選指數；清單列出這個已收錄日線來源可核對的 Yahoo 指數代碼。未標單位的其餘指數保留原值。"
        )
        wanted = known.intersection([selection] if selection else _GLOBAL)
        if not wanted:
            return
        # This compact source has ~1.5M rows. Limit decoding to the page and
        # use the reported inventory bounds as an envelope, not proof of all days.
        w = _window(
            None,
            start,
            upper,
            limit,
            result,
            bounds=(min(r[3] for r in records), max(r[4] for r in records)),
            basis="已登錄日線分段的日期外框；每個指數採當地交易日",
        )
        if not w:
            return
        lo, hi, nxt = w
        # Push simple date/symbol bounds into the columnar reader before parsing
        # JSON or clocks for a million unrelated index observations.
        f = (
            pl.scan_parquet([str(p) for p in sigs], glob=False)
            .filter(
                pl.col("date").is_between(pl.lit(lo), pl.lit(hi))
                & pl.col("_scope_key").is_in(sorted(wanted))
                & (pl.col("_provider") == "yfinance")
                & (pl.col("_openbb_endpoint") == "index.price.historical")
            )
            .select(
                "date", "_scope_key", "symbol", "close", "_retrieved_at", "_query_json"
            )
            .collect()
        )
        pts = defaultdict(list)
        accepted = {}
        for d, sym, reported, raw, raw_at, query in f.iter_rows():
            stamp = macro._clock(raw_at)
            v = _num(raw)
            if not (
                stamp
                and stamp <= cutoff
                and (reported is None or str(reported) == sym)
                and _index_query(query) == sym
                and d <= stamp.date().isoformat()
                and _iso(d)
            ):
                continue
            prev = accepted.get((d, sym))
            if prev is None or prev[0] < stamp:
                accepted[d, sym] = (stamp, v)
            elif prev[0] == stamp and prev[1] != v:
                accepted[d, sym] = (stamp, None)
        for (d, sym), (stamp, v) in accepted.items():
            if v is not None:
                unit = "點" if sym in _GLOBAL else "來源原值（單位未標）"
                pts[sym, _GLOBAL.get(sym, sym), unit].append(
                    _point(d, v, stamp.isoformat())
                )
        if records != segments() or any(
            sig != macro._stat(p) for p, sig in sigs.items()
        ):
            raise ValueError("compact generation changed")
        _points_out(pts, result)
        if nxt:
            result["next_cursor"] = _token(
                "global_indices", cutoff.date().isoformat(), nxt
            )


def _journal_identity(fh, edge):
    st = os.fstat(fh.fileno())
    prefix = os.pread(fh.fileno(), min(edge, 512), 0)
    tail = os.pread(fh.fileno(), min(edge, 512), max(0, edge - 512))
    return hashlib.sha256(
        f"{st.st_dev}:{st.st_ino}:{edge}:".encode() + prefix + tail
    ).hexdigest()[:32]


_GREEK_SCAN = 768 * 1024
_GREEK_DATE = re.compile(rb'"trading_date"\s*:\s*"([0-9]{4}-[0-9]{2}-[0-9]{2})"')


@lru_cache(maxsize=2)
def _journal_days(path, generation):
    """Sparse byte envelopes for old-date jumps, never assume chronological append order.

    Only built for a historical jump; the latest page remains a bounded tail.
    A malformed record leaves the whole block unprunable. The index stores two
    dates and two byte offsets per block, never a second copy of the journal.
    """
    chunks = []
    with path.open("rb") as f:
        while True:
            start = f.tell()
            batch = f.read(_GREEK_SCAN // 2)
            if not batch:
                break
            if not batch.endswith(b"\n"):
                batch += f.readline(65536)
            dates = set()
            first = _GREEK_DATE.search(batch)
            # The producer writes one plain ISO trading_date per JSON line.
            # Usually hundreds of consecutive decisions share exactly one day.
            # C-level byte counts prove all literal native fields have the same
            # value without splitting the block into hundreds of Python objects.
            # Escaped keys are not safely prunable by byte inspection.
            if first is not None and b"\\u" not in batch:
                occurrences = batch.count(b'"trading_date"')
                if occurrences == batch.count(b"\n") == batch.count(first.group()):
                    dates.add(first[1])
                else:
                    for line in batch.splitlines():
                        match = _GREEK_DATE.search(line)
                        if (
                            not match
                            or _GREEK_DATE.search(line, match.end())
                            or len(line) > 65536
                        ):
                            dates.clear()
                            break
                        dates.add(match[1])
            chunks.append(
                (
                    start,
                    f.tell(),
                    min(dates).decode() if dates else None,
                    max(dates).decode() if dates else None,
                )
            )
    if macro._stat(path) != generation:
        raise ValueError("calibration source changed during date indexing")
    return tuple(chunks)


def _greeks(root, result, cutoff, start, upper, limit, parts):
    path = (
        root
        / "service_data/live/shioaji_taifex_volatility_simulation/calibrations.jsonl"
    )
    result["note"] = (
        "僅列已記錄模型的跨式 Delta；不是每口選擇權的 Delta。Gamma、Theta、Vega、Rho 無此來源，不以日 K 推估。"
    )
    with path.open("rb") as fh:
        st = os.fstat(fh.fileno())
        if parts:
            edge, offset, identity = int(parts[0]), int(parts[1]), parts[2]
            if (
                edge > st.st_size
                or offset > edge
                or _journal_identity(fh, edge) != identity
            ):
                raise ValueError("calibration journal changed")
        else:
            edge = offset = st.st_size
            identity = _journal_identity(fh, edge)

        def endpoints():
            first = os.pread(fh.fileno(), 65536, 0).splitlines()
            last = os.pread(
                fh.fileno(), min(65536, edge), max(0, edge - 65536)
            ).splitlines()

            def stamp(lines):
                for line in lines:
                    try:
                        return _iso(json.loads(line)["trading_date"]).isoformat()
                    except (TypeError, ValueError, KeyError):
                        continue

            return stamp(first[:1]), stamp(reversed(last[-2:]))

        a, b = endpoints()
        output = []
        result["coverage"].update(
            source_start=a,
            source_end=b,
            basis="原生校準日誌首尾的交易日，未推定中間完整",
        )
        if not offset:
            return
        if edge > _GREEK_SCAN and b and upper.isoformat() < b:
            # No blind backwards paging through months of unrelated 1 GB+ logs.
            indexed = _journal_days(path, macro._stat(path))
            admissible = next(
                (
                    (beg, last)
                    for beg, last, day_lo, day_hi in reversed(indexed)
                    if beg < offset
                    and (
                        not day_lo
                        or (
                            day_lo <= upper.isoformat()
                            and (not start or day_hi >= start.isoformat())
                        )
                    )
                ),
                None,
            )
            if not admissible:
                return
            offset = min(offset, admissible[1])
        # Cursor is a byte position in the pinned append prefix. Do not read a
        # gigabyte of journal or presume that recovery records are date-sorted.
        low = max(0, offset - _GREEK_SCAN)
        block = os.pread(fh.fileno(), offset - low, low)
        if low:
            nl = block.find(b"\n")
            if nl < 0:
                raise ValueError("unbounded calibration row")
            low += nl + 1
            block = block[nl + 1 :]
        if offset == edge and not block.endswith(b"\n"):
            # An incomplete append is not a committed calibration.
            block = block[: block.rfind(b"\n") + 1]
        pos = low + len(block)
        for line in reversed(block.splitlines(keepends=True)):
            pos -= len(line)
            if len(line) > 65536:
                raise ValueError("unbounded calibration row")
            try:
                r = json.loads(line)
                d = _iso(r["trading_date"])
                at = macro._clock(r["recorded_at_utc"])
                ns = r["decision_ts_ns"]
                if type(ns) is not int or not 0 < ns < 10**19:
                    continue
                decision = datetime.fromtimestamp(ns / 1e9, macro._TW)
                v = _num(r.get("straddle_delta"))
                if not (
                    at
                    and decision <= at <= cutoff
                    and d <= upper
                    and (not start or d >= start)
                    and v is not None
                    and isinstance(r["model_id"], str)
                    and isinstance(r["series"], str)
                    and _num(r.get("strike")) is not None
                ):
                    continue
                output.append(
                    {
                        "date": d.isoformat(),
                        "label": str(r.get("strategy_id") or r["model_id"])[:120],
                        "model": r["model_id"][:80],
                        "series": r["series"][:120],
                        "strike": r["strike"],
                        "unit": "跨式 Delta",
                        "value": v,
                        "session": r.get("session")
                        if r.get("session") in ("day", "night")
                        else None,
                        "decision_at": decision.isoformat(),
                        "decision_epoch_ns": str(ns),
                        "observed_at": at.isoformat(),
                        "record_offset": pos,
                    }
                )
            except (
                KeyError,
                AttributeError,
                ValueError,
                TypeError,
                OverflowError,
                OSError,
            ):
                continue
            if len(output) == limit:
                break
        if pos:
            result["next_cursor"] = _token(
                "greeks", cutoff.date().isoformat(), edge, pos, identity
            )
        final = os.fstat(fh.fileno())
        path_stat = path.stat()
        if (
            (final.st_dev, final.st_ino) != (path_stat.st_dev, path_stat.st_ino)
            or final.st_size < edge
            or _journal_identity(fh, edge) != identity
        ):
            raise ValueError("calibration journal changed")
        result["rows"] = output
        if output:
            result["coverage"].update(
                page_start=min(r["date"] for r in output),
                page_end=max(r["date"] for r in output),
            )


@lru_cache(maxsize=4)
def _official_chain(path, sig, sha, body_sha, num, at):
    import pyarrow.parquet as pq

    if path.is_symlink() or sig[2] > 64 * 1024**2:
        raise ValueError("invalid normalized snapshot")
    names = [
        "Contract",
        "CallPut",
        "ContractMonth(Week)",
        "StrikePrice",
        "Delta",
        "ContractSettlementDay",
        "_source_path",
        "_content_sha256",
        "_captured_at_utc",
    ]
    if path.suffix == ".json":
        from stockagent.data.partitioned_parquet import ParquetSource

        # Pin the generation selected by the capture receipt, not the logical
        # working head (it may have advanced to a different vintage).
        with ParquetSource(path) as source:
            identity = (source.manifest or {}).get("source_identity", {})
            if (
                source.byte_sha256 != sha
                or source.rows != num
                or identity.get("contract") != "provider_native_working_table_v1"
                or identity.get("root") != "data_taifex_public_history"
                or identity.get("logical_name") != body_sha + ".parquet"
            ):
                raise ValueError("wrong normalized delta generation")
            table = source.read(columns=names)
    else:
        # Direct receipts address the original file bytes, even if a newer
        # working reference now sits beside that file.
        with path.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != sha:
                raise ValueError("unverified normalized snapshot")
            f.seek(0)
            with pq.ParquetFile(f) as reader:
                if reader.metadata.num_rows != num:
                    raise ValueError("delta row count mismatch")
                table = reader.read(columns=names)
    if set(table.column_names) != set(names) or table.num_rows != num:
        raise ValueError("missing delta source field or row")
    if macro._stat(path) != sig:
        raise ValueError("delta snapshot changed")
    cells = {}
    clocks, expiries = {}, {}
    for (
        product,
        right,
        series,
        strike,
        raw,
        settlement,
        endpoint,
        proof,
        raw_clock,
    ) in zip(*(table[c].to_pylist() for c in names), strict=True):
        v = _num(raw)
        price = _num(strike)
        if raw_clock not in clocks:
            clocks[raw_clock] = macro._clock(raw_clock)
        capture = clocks[raw_clock]
        if (
            endpoint != "/DailyOptionsDelta"
            or proof != body_sha
            or capture is None
            or capture > at
            or not isinstance(product, str)
            or not re.fullmatch(r"[A-Z0-9]{2,10}", product)
            or right not in ("買權", "賣權")
            or not isinstance(series, str)
            or not re.fullmatch(r"[0-9A-Za-z]{4,14}", series)
            or not price
            or price <= 0
            or not re.fullmatch(r"[0-9]{8}", str(settlement))
            or v is None
            or not -1 <= v <= 1
        ):
            continue
        if settlement not in expiries:
            try:
                expiries[settlement] = date.fromisoformat(settlement).isoformat()
            except ValueError:
                expiries[settlement] = None
        expiry = expiries[settlement]
        if expiry is None:
            continue
        cell = (product, series, expiry, price, right)
        cells[cell] = v if cell not in cells or cells[cell] == v else None
    return tuple(sorted((*cell, v) for cell, v in cells.items() if v is not None))


@lru_cache(maxsize=4)
def _delta_raw_body(raw, sig, sha, size):
    import gzip

    if type(size) is not int or not 0 < size <= 64 * 1024**2:
        raise ValueError("invalid native delta size")
    with gzip.open(raw, "rb") as stream:
        body = stream.read(size + 1)
    if (
        len(body) != size
        or hashlib.sha256(body).hexdigest() != sha
        or macro._stat(raw) != sig
    ):
        raise ValueError("unverified native delta response")


def _receipt_delta(base, receipt_path, receipt, day, at):
    from scripts.download_taifex_openapi_catalog import _valid_receipt
    from stockagent.data.partitioned_parquet import ParquetSource

    body, sha = receipt.get("response_sha256"), receipt.get("normalized_sha256")
    if (
        receipt_path.resolve(strict=True)
        != base / "receipts/openapi" / day / "daily_options_delta.json"
        or not _SHA.fullmatch(str(body))
        or not _SHA.fullmatch(str(sha))
        or receipt.get("source_url")
        != "https://openapi.taifex.com.tw/v1/DailyOptionsDelta"
        or receipt.get("point_in_time_rule") != "not_available_before_captured_at_utc"
    ):
        raise ValueError("invalid official delta owner")
    raw_rel = str(receipt.get("raw_path", ""))
    rel = str(receipt.get("normalized_path", ""))
    head = "shards/openapi/daily_options_delta/"
    if raw_rel not in {
        f"raw/openapi/daily_options_delta/{body}.json.gz",
        f"raw/openapi/daily_options_delta/{body}.csv.gz",
    } or (
        rel != f"{head}{body}.parquet"
        and not re.fullmatch(
            re.escape(head)
            + r"_working_incremental_v1/[0-9a-f]{24}/"
            + body
            + r"\.parquet\.manifest\.json\.parts/generation_[0-9a-f]{64}\.json",
            rel,
        )
    ):
        raise ValueError("unregistered delta receipt path")
    raw, path = base / raw_rel, base / rel
    if raw.resolve(strict=True) != raw or path.resolve(strict=True) != path:
        raise ValueError("redirected delta source")
    rs, sig, head_sig = macro._stat(raw), macro._stat(path), macro._stat(receipt_path)
    # The acquisition owner's canonical receipt validator checks compressed
    # bytes, immutable generations, ALL member digests/rows, including cache
    # hits below. A bad complete receipt is "unavailable", not an empty day.
    with ParquetSource(path) if path.suffix == ".json" else nullcontext():
        if _valid_receipt(base, _iso(day), "/DailyOptionsDelta") != receipt:
            raise ValueError("unverified official delta source receipt")
        _delta_raw_body(raw, rs, body, receipt.get("response_bytes"))
        data = _official_chain(path, sig, sha, body, receipt["rows"], at)
        if (rs, sig, head_sig) != (
            macro._stat(raw),
            macro._stat(path),
            macro._stat(receipt_path),
        ):
            raise ValueError("changed delta source")
        return data


def _official_delta(root, result, cutoff, start, upper, limit, parts):
    base = root.resolve(strict=True) / "data_taifex_public_history"
    if base.is_symlink():
        raise ValueError("unregistered delta owner root")
    rec = base / "receipts/openapi"
    result.update(
        source_label="臺灣期貨交易所",
        source_url="https://openapi.taifex.com.tw/v1/DailyOptionsDelta",
        note="日期為實際取得快照；原表無交易日欄。契約結算日不是觀測日。只列來源提供的 Delta。",
        columns=[
            {"key":"date","label":"快照日期"},
            {"key":"observed_at","label":"取得時間"},
            {"key":"product","label":"商品"},{"key":"series","label":"到期別"},
            {"key":"expiry","label":"契約結算日"},{"key":"strike","label":"履約價"},
            {"key":"right","label":"權別"},{"key":"value","label":"官方 Delta","exact":True},
        ],
    )
    dates = sorted(
        (
            p.parent.name
            for p in rec.glob("????-??-??/daily_options_delta.json")
            if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", p.parent.name)
        ),
        reverse=True,
    )
    if not dates and not parts:
        return
    fence = _delta_interval(start, upper)
    if dates:
        result["coverage"].update(
            source_start=dates[-1],
            source_end=dates[0],
            basis="收據日期外框，不代表每個交易日都有快照；資料逐份核對。",
        )
    if parts:
        upper = min(upper, _iso(parts[1]))
    dates = [
        d
        for d in dates
        if (start is None or d >= start.isoformat()) and d <= upper.isoformat()
    ]
    def changed():
        result.update(status="source_changed", reason="restart_query_for_new_generation")

    if parts and (not dates or dates[0] != parts[1]):
        changed()
        return
    unverified = []
    from polars.exceptions import PolarsError

    for i, d in enumerate(dates):
        receipt_path = rec / d / "daily_options_delta.json"
        begin = int(parts[2]) if parts and i == 0 else 0
        pinned = bool(begin)
        try:
            receipt = _doc(receipt_path)
            at = macro._clock(receipt.get("captured_at_utc"))
            sha = receipt.get("normalized_sha256")
            if pinned and (parts[3] != sha or at is None or at > cutoff):
                changed()
                return
            if at is not None and (at > cutoff or receipt.get("status") == "source_empty" and not pinned):
                continue
            if at is None or receipt.get("status") != "complete":
                raise ValueError("incomplete delta receipt")
            data = _receipt_delta(base, receipt_path, receipt, d, at)
            if not data or begin >= len(data):
                raise ValueError("no admissible delta rows for this page")
        except (ValueError, KeyError, TypeError, OSError, PolarsError):
            # A rejected day is not no-trade/no-data, and cannot invalidate
            # a separately authenticated day. Never replace a pinned page.
            if pinned:
                changed()
                return
            unverified.append(d)
            continue
        for prod, series, expiry, strike, right, value in data[
            begin : begin + limit - len(result["rows"])
        ]:
            result["rows"].append(
                {
                    "date": d,
                    "observed_at": at.isoformat(),
                    "label": prod + " " + series + " " + right,
                    "product": prod,
                    "series": series,
                    "expiry": expiry,
                    "strike": strike,
                    "right": right,
                    "unit": "官方 Delta",
                    "value": value,
                    "date_basis": "capture_date",
                }
            )
            begin += 1
        if len(result["rows"]) >= limit:
            if begin < len(data):
                result["next_cursor"] = _token(
                    "greeks", cutoff.date().isoformat(), "taifex", d, begin, sha, fence
                )
            elif i + 1 < len(dates):
                result["next_cursor"] = _token(
                    "greeks", cutoff.date().isoformat(), "taifex", dates[i + 1], 0, "0", fence
                )
            break
    if unverified:
        result.update(status="partial" if result["rows"] else "unavailable",
                      unverified_capture_dates=unverified,
                      note=result["note"]+" 有快照未通過收據／原檔核對，未納入數值。")
    if result["rows"]:
        result["coverage"].update(
            page_start=result["rows"][-1]["date"], page_end=result["rows"][0]["date"],
        )


def build_market_source_observations(
    repo: Path,
    *,
    day: str,
    now: datetime,
    owner: bool = False,
    start: str | None = None,
    end: str | None = None,
    section: str | None = None,
    cursor: str | None = None,
    limit: int = 120,
    series: str | None = None,
) -> dict:
    """Page native history. 'day' is the evidence cutoff; only calendars allow a future 'end'.

    Omit 'start' to page back to the source boundary. Selected time remains
    fixed while the cursor moves. Callers must enforce an owner-only route.
    """
    selected = _iso(day)
    floor = _iso(start) if start else None
    ceiling = _iso(end) if end else selected
    if (
        now.utcoffset() is None
        or selected > now.astimezone(macro._TW).date()
        or section is not None
        and section not in SECTIONS
        or (floor and floor > ceiling)
        or ceiling > selected
        and section != "calendar"
        or type(limit) is not int
        or not 1 <= limit <= 366
        or series is not None
        and (
            not isinstance(series, str)
            or not (
                section == "global_indices"
                and re.fullmatch(r"\^[A-Za-z0-9][A-Za-z0-9.=_-]{0,39}", series)
                or section == "futures_night"
                and re.fullmatch(r"[A-Z0-9]{2,6}", series)
                or section == "greeks"
                and series in ("official_contract_delta", "model_straddle_delta")
            )
        )
    ):
        raise ValueError("invalid market-source selection")
    cutoff = min(
        datetime.combine(selected, time.max, macro._TW), now.astimezone(macro._TW)
    )
    parts = []
    if cursor:
        if not section or not isinstance(cursor, str) or len(cursor) > 220:
            raise ValueError("invalid market-source cursor")
        fields = cursor.split("~")
        if fields[:3] != ["v1", section, day]:
            raise ValueError("wrong cursor scope")
        parts = fields[3:]
        if section == "greeks":
            if series == "official_contract_delta":
                if not (
                    len(parts) == 5
                    and parts[0] == "taifex"
                    and _iso(parts[1])
                    and re.fullmatch(r"[0-9]{1,8}", parts[2])
                    and (
                        parts[3] == "0" and parts[2] == "0" or _SHA.fullmatch(parts[3])
                    )
                    and re.fullmatch(r"[0-9a-f]{24}", parts[4])
                ):
                    raise ValueError("invalid delta cursor")
                if parts[4] != _delta_interval(floor, ceiling):
                    raise ValueError("wrong delta cursor interval")
            elif not (
                len(parts) == 3
                and all(re.fullmatch(r"[0-9]{1,19}", v) for v in parts[:2])
                and re.fullmatch(r"[a-f0-9]{32}", parts[2])
            ):
                raise ValueError("invalid journal cursor")
        else:
            if (
                not parts
                or len(parts) != 1
                and not (
                    section == "news"
                    and len(parts) == 3
                    and re.fullmatch(r"[0-9]{1,7}", parts[1])
                    and _SHA.fullmatch(parts[2])
                )
            ):
                raise ValueError("invalid date cursor")
            ceiling = min(ceiling, _iso(parts[0]))
    sections = []
    if owner is not True:
        return {
            "contract": CONTRACT,
            "as_of_date": day,
            "observed_at": cutoff.isoformat(),
            "read_only": True,
            "sections": [
                {**_shell(k), "status": "restricted"}
                for k in ([section] if section else SECTIONS)
            ],
        }
    from polars.exceptions import PolarsError

    for key in [section] if section else SECTIONS:
        out = _shell(key)
        try:
            args = (Path(repo), out, cutoff, floor, ceiling, limit, parts)
            if key in ("sectors", "institutions"):
                _cash(Path(repo), key, *args[1:])
            elif key == "futures_night":
                _night(*args, now.astimezone(macro._TW).date(), series)
            elif key == "global_indices":
                _global_rows(*args, series)
            elif key == "greeks":
                out["available_series"] = [
                    {"key": "model_straddle_delta", "label": "策略模型｜跨式 Delta"},
                    {
                        "key": "official_contract_delta",
                        "label": "期交所｜逐契約 Delta 取得快照",
                    },
                ]
                if series == "official_contract_delta":
                    _official_delta(*args)
                else:
                    _greeks(*args)
            else:
                {"calendar": _vintage_events, "news": _news, "macro": _macro_history}[
                    key
                ](*args)
            if key == "calendar" and end is not None:
                # With a requested end never add events outside the selected range.
                out["upcoming"] = [r for r in out["rows"] if r["date"] > day]
                out["rows"] = [r for r in out["rows"] if r["date"] <= day]
            if out["status"] == "not_observed" and (
                out["rows"]
                or out.get("upcoming")
                or any(s["series"] for s in out["series"])
            ):
                out["status"] = "verified"
        except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, PolarsError):
            # Do not leak paths, raw records or SQLite errors through even a
            # personal dashboard; another section can still be independently usable.
            out = _shell(key)
            out["status"] = "unavailable"
            out["note"] = "來源版本、權限或必要欄位未通過；未補造數值。"
        sections.append(out)
    return {
        "contract": CONTRACT,
        "as_of_date": day,
        "observed_at": cutoff.isoformat(),
        "read_only": True,
        "sections": sections,
    }
