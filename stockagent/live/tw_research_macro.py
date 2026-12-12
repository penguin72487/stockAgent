"""Point-in-time public research observations from licensed local full-capture tables.

The download partition, acquisition instant and native observation period are
three different clocks. Select an actual eligible capture, never splice two
vintages or surface owner-only derived values when a public source is missing.
"""
from __future__ import annotations

import calendar
import json
import math
import re
import threading
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime, time
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo


_TW = ZoneInfo("Asia/Taipei")
_DGBAS = "https://ws.dgbas.gov.tw/001/Upload/461/relfile/11525/"
_CBC = "https://www.cbc.gov.tw/public/data/OpenData/"
_MONEY = ("中央銀行", "cbc_money_aggregates", 6024, "1987年5月起貨幣總計數日平均數(月資料)",
          _CBC + "經研處/EF15M01.csv", ("期間",))
_CUSTOMS = ("財政部關務署", "mof_customs_trade", 6053, "海關進出口通關貨物統計數值",
            "https://opendata.customs.gov.tw/data/6053/csv.csv", ("年度", "月份"))


@dataclass(frozen=True)
class Indicator:
    key: str
    label: str
    topic: str
    frequency: str
    unit: str
    issuer: str
    dataset: str
    gov_id: int
    resource: str
    download: str
    native: tuple[str, ...]
    amount: str
    select: tuple[tuple[str, str], ...] = ()
    aliases: tuple[str, ...] = ()


_INDICATORS = (
    Indicator("overnight_rate", "金融業隔夜拆款利率", "貨幣與利率", "日", "%", "中央銀行",
              "cbc_overnight_rate", 6023, "resource_0", _CBC + "WebF2.csv", ("日期",), "利率[%]"),
    Indicator("fx_reserves", "外匯存底", "外匯", "月", "十億美元", "中央銀行",
              "cbc_fx_reserves", 6025, "resource_0", _CBC + "WebF3.csv", ("日期",), "金額"),
    # The EF15 monthly average (not EF17 month end) has a literal space in its native headings.
    Indicator("m1b_yoy", "M1B 貨幣總計數年增率（日平均）", "貨幣與利率", "月", "%",
              *_MONEY, "貨幣總計數 -Ｍ１Ｂ-年增率", aliases=("貨幣總計數-Ｍ１Ｂ-年增率",)),
    Indicator("m2_yoy", "M2 貨幣總計數年增率（日平均）", "貨幣與利率", "月", "%",
              *_MONEY, "貨幣總計數 -Ｍ２-年增率", aliases=("貨幣總計數-Ｍ２-年增率",)),
    Indicator("cpi", "消費者物價總指數", "物價", "月", "點（2021=100）", "行政院主計總處",
              "dgbas_cpi_basic", 6019, "消費者物價基本分類指數", _DGBAS + "230555/pr0101a1m.xml",
              ("TIME_PERIOD",), "Item_VALUE", (("FREQ", "M"), ("TYPE", "原始值"),
               ("Item", "總指數(指數基期：民國110年=100)"))),
    Indicator("unemployment", "失業率（總計）", "就業", "月", "%", "行政院主計總處",
              "dgbas_unemployment_rate", 6637, "失業率", _DGBAS + "230038/mp0101a07.xml",
              ("年月別_Year_and_month",), "總計_Total_百分比"),
    Indicator("trade_balance", "海關出入超", "對外貿易", "月", "新臺幣千元", *_CUSTOMS, "出入超(新臺幣千元)"),
    Indicator("exports", "海關出口總值", "對外貿易", "月", "新臺幣千元", *_CUSTOMS, "出口總值(新臺幣千元)"),
    Indicator("imports", "海關進口總值", "對外貿易", "月", "新臺幣千元", *_CUSTOMS, "進口總值(新臺幣千元)"),
    Indicator("real_gdp_yoy_sa", "實質 GDP 年增率（季調）", "經濟成長", "季", "%", "行政院主計總處",
              "dgbas_gdp_expenditure_sa", 6689, "國民所得統計-經季節調整之國內生產毛額依支出分-季",
              _DGBAS + "230514/na8102a3q.xml", ("TIME_PERIOD",), "Item_VALUE",
              (("FREQ", "Q"), ("TYPE", "年增率(%)"),
               ("Item", "金額(新臺幣百萬元)、連鎖實質值(2021為參考年)_1.國內生產毛額:2--3合計"))),
)
_LIMITS = {"日": 90, "月": 24, "季": 12}
# Group only indicators on the exact same distribution, native clocks and series axes.
_GROUPS = {}
for _s in _INDICATORS:
    _GROUPS.setdefault((_s.dataset, _s.gov_id, _s.resource, _s.download, _s.native, _s.select), []).append(_s)
_LOCKS = {key: threading.Lock() for key in _GROUPS}
_CACHES = {key: OrderedDict() for key in _GROUPS}


def _stat(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


@lru_cache(maxsize=36)
def _grant(spec, path, generation):
    if path.is_symlink() or generation[2] > 256 * 1024:
        raise ValueError("invalid official catalogue entry")
    meta = json.loads(path.read_bytes())
    if (not isinstance(meta, dict) or str(meta.get("datasetId")) != str(spec.gov_id)
            or str(meta.get("license")) != "1" or not isinstance(meta.get("distribution"), list)
            or not any(isinstance(r, dict) and r.get("resourceDownloadUrl") == spec.download
                       for r in meta["distribution"]) or _stat(path) != generation):
        raise ValueError("unconfirmed official dataset, license or distribution")


def _clock(raw):
    try:
        stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return stamp.astimezone(_TW) if stamp.utcoffset() is not None else None
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None


def _period(spec, values):
    """Return (period end, labelled period) strictly from the native columns."""
    native = str(values[0])
    try:
        if spec.frequency == "日":
            if not re.fullmatch(r"[0-9]{4}/[0-9]{1,2}/[0-9]{1,2}", native):
                return None
            day = date(*map(int, native.split("/")))
            return day, day.isoformat()
        if len(values) == 2:  # Customs: Republic of China year, then calendar month.
            if not re.fullmatch(r"[0-9]{2,3}", native) or not re.fullmatch(r"[0-9]{1,2}", str(values[1])):
                return None
            year, month = int(native) + 1911, int(values[1])
        elif spec.frequency == "季":
            if not re.fullmatch(r"[0-9]{4}Q[1-4]", native):
                return None
            year, quarter = int(native[:4]), int(native[-1])
            month = quarter * 3
            return date(year, month, calendar.monthrange(year, month)[1]), f"{year:04d}-Q{quarter}"
        else:
            sep = r"\." if spec.key == "fx_reserves" else "M"
            if not re.fullmatch(r"[0-9]{4}" + sep + r"[0-9]{2}", native):
                return None
            year, month = int(native[:4]), int(native[5:])
        return date(year, month, calendar.monthrange(year, month)[1]), f"{year:04d}-{month:02d}"
    except (TypeError, ValueError, OverflowError):
        return None


def _value(spec, raw):
    try:
        text = str(raw).strip()
        if "," in text and not re.fullmatch(r"[+-]?[0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?", text):
            return None
        value = float(text.replace(",", ""))
    except (TypeError, ValueError):
        return None
    if (not math.isfinite(value) or spec.key in {"fx_reserves", "cpi"} and value <= 0
            or spec.key in {"exports", "imports"} and value < 0
            or spec.key == "unemployment" and not 0 <= value <= 100):
        return None
    return value


def _base(source, spec):
    import polars as pl

    return source.scan().filter(
        (pl.col("_dataset") == spec.dataset) & (pl.col("_source") == "data.gov.tw")
        & (pl.col("_data_gov_id").cast(pl.String) == str(spec.gov_id))
        & (pl.col("_url") == spec.download) & (pl.col("_resource") == spec.resource))


def _captures(source, spec):
    import polars as pl

    grouped = {}
    stamps = _base(source, spec).select(
        pl.col("date").cast(pl.String), "_downloaded_at_utc").unique().collect()
    for partition, raw_at in stamps.iter_rows():
        at = _clock(raw_at)
        if at is not None and at.date().isoformat() == partition:
            grouped.setdefault(at, []).append(raw_at)
    return tuple((at, tuple(sorted(raw))) for at, raw in sorted(grouped.items(), reverse=True))


def _points(source, specs, at, raw_clocks):
    import polars as pl

    spec = specs[0]
    names = set(source.schema.names)
    bindings = [(s, [col for col in (s.amount, *s.aliases) if col in names]) for s in specs]
    bindings = [(s, cols) for s, cols in bindings if cols]
    if not bindings:
        return {}
    capture = _base(source, spec).filter(
        (pl.col("date").cast(pl.String) == at.date().isoformat())
        & pl.col("_downloaded_at_utc").is_in(list(raw_clocks)))
    for column, expected in spec.select:
        capture = capture.filter(pl.col(column) == expected)
    values = {s.key: {} for s, _ in bindings}
    data = capture.select(*spec.native, *(col for _, cols in bindings for col in cols)).unique().collect()
    for row in data.iter_rows():
        n = len(spec.native)
        period = _period(spec, row[:n])
        if period is None or period[0] > at.date():
            continue
        for item, columns in bindings:
            cell = values[item.key]
            candidates = {_value(item, raw) for raw in row[n:n+len(columns)] if raw is not None and raw != ""}
            n += len(columns)
            value = next(iter(candidates)) if len(candidates) == 1 else None
            # Conflicting rows at one acquisition instant have no preferred value.
            cell[period] = value if period not in cell or cell[period] == value else None
    return {item.key: tuple(sorted((end.isoformat(), period, val)
                                   for (end, period), val in values[item.key].items()
                                   if val is not None)[-_LIMITS[item.frequency]:]) for item, _ in bindings}


def _cached(cache, key, build, source):
    if key not in cache:
        candidate = build()
        source.verify()  # A failed, mixed-generation decode may never seed a future read.
        cache[key] = candidate
        if len(cache) > 24:  # capture indices and date-scoped read models; never unbounded by queries.
            cache.popitem(last=False)
    cache.move_to_end(key)
    return cache[key]


def _history_points(source, specs, captures, cutoff):
    """Latest eligible vintage *for each native period*, in one column scan.

    A later rolling distribution may omit older periods. An explicitly null
    or contradictory observation at the most recent eligible vintage is a gap,
    never permission to resurrect a superseded number.
    """
    import polars as pl

    first = specs[0]
    stamps = {raw: at for at, versions in captures if at <= cutoff for raw in versions}
    bindings = [(s, [c for c in (s.amount, *s.aliases) if c in source.schema.names]) for s in specs]
    bindings = [(s, cs) for s, cs in bindings if cs]
    if not stamps or not bindings:
        return {}
    scan = _base(source, first).filter(pl.col("_downloaded_at_utc").is_in(list(stamps)))
    for column, value in first.select:
        scan = scan.filter(pl.col(column) == value)
    fields = list(dict.fromkeys((*first.native, *(c for _, cs in bindings for c in cs))))
    # Filter to the newest verified acquisition for each native period before
    # materializing values in Python. Ties remain for conflicting-value checks.
    order = {stamp: i for i, stamp in enumerate(sorted(set(stamps.values())))}
    ranks = {raw: order[at] for raw, at in stamps.items()}
    indices = scan.select("date", "_downloaded_at_utc", *fields).with_columns(
        pl.col("_downloaded_at_utc").replace_strict(ranks,return_dtype=pl.Int64).alias("__v"),
        pl.col("_downloaded_at_utc").replace_strict({s:a.date().isoformat() for s,a in stamps.items()}).alias("__partition"))
    current = indices.filter(pl.col("date").cast(pl.String)==pl.col("__partition")).filter(
        pl.col("__v")==pl.col("__v").max().over(list(first.native))).select("_downloaded_at_utc", *fields).unique().collect()
    values = {s.key:{} for s,_ in bindings}
    for row in current.iter_rows(named=True):
        at = stamps[row["_downloaded_at_utc"]]
        period = _period(first, tuple(row[c] for c in first.native))
        if period is None or period[0] > at.date():
            continue
        for s, cs in bindings:
            seen = {_value(s,row[c]) for c in cs if row[c] not in (None, "")}
            value = next(iter(seen)) if len(seen)==1 else None
            prior = values[s.key].get(period)
            if prior is None or at > prior[0]:
                values[s.key][period] = (at, value)
            elif at == prior[0] and value != prior[1]:
                values[s.key][period] = (at, None)
    return {k: tuple((d.isoformat(), label, value, at.isoformat()) for (d,label),(at,value) in sorted(data.items()))
            for k,data in values.items()}


def _series(root, group, specs, cutoff, *, full_history=False, start=None):
    from polars.exceptions import PolarsError
    from stockagent.data.partitioned_parquet import ParquetSource

    spec = specs[0]
    results = [{"key": s.key, "label": s.label, "topic": s.topic, "frequency": s.frequency,
                "unit": s.unit, "source_label": s.issuer, "source_url": f"https://data.gov.tw/dataset/{s.gov_id}",
                "status": "not_observed", "age_days": None, "capture_age_days": None, "series": []} for s in specs]
    try:
        catalog = root / "metadata" / f"{spec.dataset}.json"
        generation = _stat(catalog)
        _grant(spec, catalog, generation)
        with _LOCKS[group], ParquetSource(root / f"{spec.dataset}.parquet") as source:
            # Opening the canonical fence also verifies *all* member identities on cache hits.
            gen = (source.path, source.byte_sha256, *(source.before[field] for field in
                   ("device", "inode", "size", "mtime_ns", "ctime_ns")))
            cache = _CACHES[group]
            captures = _cached(cache, (gen, None), lambda: _captures(source, spec), source)
            chosen = next(((at, raw) for at, raw in captures if at <= cutoff), None)
            if chosen:
                at, raw = chosen
                points = (_cached(cache, (gen, at, "history"), lambda: _history_points(source, specs, captures, cutoff), source)
                          if full_history else _cached(cache, (gen, at), lambda: _points(source, specs, at, raw), source))
                for result in results:
                    key = result["key"]
                    if key not in points:
                        result["status"] = "unavailable"  # missing column cannot hide other verified series
                    elif points[key]:
                        result["series"] = [{"date": p[0], "period": p[1], "value": p[2],
                                             "observed_at": p[3] if full_history else at.isoformat()}
                                            for p in points[key] if not start or p[0] >= start]
                        result["status"] = "verified" if any(p["value"] is not None for p in result["series"]) else "not_observed"
                        result["available_dates"] = [points[key][0][0], points[key][-1][0]]
                        # Factual ages, not a claim that a provider met or missed a release schedule.
                        result["age_days"] = (cutoff.date() - date.fromisoformat(points[key][-1][0])).days
                        result["capture_age_days"] = (cutoff.date() - at.date()).days
        if _stat(catalog) != generation:
            raise ValueError("public grant changed during read")
    except (OSError, KeyError, TypeError, ValueError, PolarsError):
        for result in results:
            result.update(status="unavailable", series=[], age_days=None, capture_age_days=None)
    return results


def build_macro_observations(raw_root: Path, *, day: str, now: datetime, start: str | None = None,
                             full_history: bool = False) -> list[dict]:
    """Read compact overview series or all native periods known at the cutoff.

    A historical date stops at that day's Taipei midnight boundary, not the
    latest revised release on disk. The current day stops precisely at now.
    Absence, stale native periods and unavailable licensed sources are not zeros.
    """
    session = date.fromisoformat(day)
    if start is not None and (date.fromisoformat(start).isoformat() != start or start > day):
        raise ValueError("invalid macro history start")
    if now.utcoffset() is None or session.isoformat() != day or session > now.astimezone(_TW).date():
        raise ValueError("expected a past or current ISO session and an aware observation clock")
    cutoff = min(now.astimezone(_TW), datetime.combine(session, time.max, _TW))
    return [row for group, specs in _GROUPS.items() for row in _series(Path(raw_root), group, specs, cutoff,
                full_history=full_history, start=start)]
