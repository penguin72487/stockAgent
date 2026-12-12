"""Public company/fund facts from bounded, receipt-checked official observations.

Facts are neither executable quotes nor evidence that a model used a feature.
Only enumerated non-personal columns from the named OGD datasets may leave here.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re
from threading import Lock
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.live.public_daily_quotes import read_verified_date_projection


_TZ = ZoneInfo("Asia/Taipei")
_SYMBOL = re.compile(r"[0-9]{4,6}[A-Z]?")
_SHA = re.compile(r"[0-9a-f]{64}")
_NOT_APPLICABLE = object()


@dataclass(frozen=True)
class Field:
    key: str
    label: str
    column: str
    unit: str = ""
    kind: str = "text"
    optional: bool = False


@dataclass(frozen=True)
class Source:
    dataset: str
    title: str
    catalog: str
    owner: str
    endpoint: str
    code: str
    issue: str  # native publication date for snapshots; date for historical observations
    group: str
    fields: tuple[Field, ...]
    lookback: int
    period: tuple[str, ...] = ()

    @property
    def link(self) -> str:
        return "https://data.gov.tw/dataset/" + self.catalog


def _company_fields(*columns):
    specs = (
        ("short_name", "公司簡稱", "", "text"), ("legal_name", "公司全名", "", "text"),
        ("industry_code", "產業代碼", "", "text"), ("incorporated_on", "成立日期", "", "date"),
        ("listed_on", "掛牌日期", "", "date"), ("paid_in_capital", "實收資本額", "元", "integer"),
        ("issued_shares", "已發行普通股數／TDR 原股數", "股", "integer"),
    )
    supplemental = (
        ("english_name", "英文簡稱", "", "text"), ("business_id", "營利事業統一編號", "", "id8"),
        ("foreign_registration", "外國企業註冊地國", "", "text"), ("par_value", "普通股每股面額（原幣）", "", "par"),
        ("private_shares", "私募股數", "股", "integer"), ("preferred_shares", "特別股股數", "股", "integer"),
        ("report_format", "編制財務報表類型（原始代碼）", "", "text"),
    )
    return tuple(Field(key, title, col, unit, kind, optional=index >= len(specs))
                 for index, ((key, title, unit, kind), col) in enumerate(zip((*specs, *supplemental), columns, strict=True)))


_IDENTITY = {
    "listed_company": Source("twse_listed_company_basic", "證交所・上市公司基本資料", "18419", "TWSE OpenAPI",
        "https://openapi.twse.com.tw/v1/opendata/t187ap03_L", "公司代號", "出表日期", "公司基本資料",
        _company_fields("公司簡稱", "公司名稱", "產業別", "成立日期", "上市日期", "實收資本額",
                        "已發行普通股數或TDR原股發行股數", "英文簡稱", "營利事業統一編號", "外國企業註冊地國",
                        "普通股每股面額", "私募股數", "特別股", "編制財務報表類型"), 90),
    "otc_company": Source("tpex_basic_company", "櫃買中心・上櫃公司基本資料", "25036", "TPEx OpenAPI",
        "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O", "SecuritiesCompanyCode", "Date", "公司基本資料",
        _company_fields("CompanyAbbreviation", "CompanyName", "SecuritiesIndustryCode", "DateOfIncorporation",
                        "DateOfListing", "Paidin.Capital.NTDollars", "IssueShares", "Symbol", "UnifiedBusinessNo.",
                        "Registration", "ParValueOfCommonStock", "PrivateStock.shares", "PreferredStock.shares",
                        "PreparationOfFinancialReportType"), 90),
    "listed_etf": Source("twse_etf_fund_basic", "證交所・上市 ETF 基金基本資料", "157399", "data.gov.tw / TWSE",
        "https://mopsfin.twse.com.tw/opendata/t187ap47_L.csv", "基金代號", "出表日期", "基金基本資料", (
            Field("short_name", "基金簡稱", "基金簡稱"), Field("legal_name", "基金全名", "基金中文名稱"),
            Field("fund_type", "基金類型", "基金類型"), Field("tracking_index", "追蹤指數", "標的指數/追蹤指數名稱"),
            Field("incorporated_on", "成立日期", "成立日期", kind="date"),
            Field("listed_on", "掛牌日期", "上市日期", kind="date"),
            Field("fund_units", "發行單位數／轉換數", "發行單位數/轉換數", kind="integer"),
            Field("fund_english_name", "基金英文名稱", "基金英文名稱", optional=True),
            Field("fund_business_id", "基金統一編號", "基金統一編號", kind="id8", optional=True),
            Field("custom_index", "標的指數為客製化或須另揭露", "標的指數是否為客製化或需揭露相關資訊之指數", optional=True),
            Field("foreign_constituents", "包含國外成分股", "是否包含國外成分股", optional=True),
            Field("allocation_policy", "股票及債券投資比例說明", "股票及債券投資比例說明", optional=True),
            Field("has_benchmark", "是否設有績效指標", "是否設有績效指標", optional=True),
            Field("benchmark_name", "績效指標中文名稱", "績效指標中文名稱", optional=True),
            Field("benchmark_english_name", "績效指標英文名稱", "績效指標英文名稱", optional=True),
            Field("custodian", "保管機構", "保管機構", optional=True)), 90),
}
_RATIOS = (Field("pe", "本益比", "本益比", "倍", "ratio"), Field("yield_pct", "殖利率", "殖利率(%)", "%", "ratio"),
           Field("pb", "股價淨值比", "股價淨值比", "倍", "ratio"))
_VALUATION = {
    "listed_company": Source("twse_daily_valuation", "證交所・上市個股估值", "11764", "TWSE",
        "https://wwwc.twse.com.tw/rwd/zh/afterTrading/BWIBBU_d", "證券代號", "date", "收盤估值", _RATIOS, 14),
    "otc_company": Source("tpex_daily_valuation", "櫃買中心・上櫃個股估值", "11373", "TPEx",
        "https://www.tpex.org.tw/www/zh-tw/afterTrading/peQryDate", "股票代號", "date", "收盤估值", _RATIOS, 14),
}
_REVENUE_FIELDS = (
    Field("industry", "申報產業別", "產業別"),
    Field("revenue_mom_pct", "月營收月增率", "營業收入-上月比較增減(%)", "%", "ratio"),
    Field("revenue_yoy_pct", "月營收年增率", "營業收入-去年同月增減(%)", "%", "ratio"),
    Field("revenue_ytd_yoy_pct", "累計營收年增率", "累計營業收入-前期比較增減(%)", "%", "ratio"),
)
_REVENUE = {
    "listed_company": Source("twse_api_opendata_t187ap05_l", "證交所・上市公司月營收", "18420", "TWSE OpenAPI",
        "https://openapi.twse.com.tw/v1/opendata/t187ap05_L", "公司代號", "出表日期", "月營收",
        _REVENUE_FIELDS, 90, ("資料年月",)),
    "otc_company": Source("tpex_api_mopsfin_t187ap05_o", "櫃買中心・上櫃公司月營收", "56510", "TPEx OpenAPI",
        "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O", "公司代號", "出表日期", "月營收",
        _REVENUE_FIELDS, 90, ("資料年月",)),
}
# These are as-reported fiscal-period EPS, not discrete-quarter or trailing EPS.
_EPS_FIELD = (Field("basic_eps", "基本每股盈餘（財報列報期間）", "基本每股盈餘（元）", "元／股", "ratio"),)
_FINANCIAL = {
    "listed_company": Source("twse_api_opendata_t187ap06_l_ci", "證交所・上市公司綜合損益表（一般業）", "91998",
        "TWSE OpenAPI", "https://openapi.twse.com.tw/v1/opendata/t187ap06_L_ci", "公司代號", "出表日期",
        "一般業財報", _EPS_FIELD, 120, ("年度", "季別")),
    "otc_company": Source("tpex_api_mopsfin_t187ap06_o_ci", "櫃買中心・上櫃公司財報（一般業）", "94865",
        "TPEx OpenAPI", "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap06_O_ci", "SecuritiesCompanyCode", "Date",
        "一般業財報", _EPS_FIELD, 120, ("Year", "Season")),
}


def _sector_sources():
    # The two venues do not use the same raw column names, even for the same
    # template. OTC securities uses mixed Chinese/English; its financial-
    # holding template uses Chinese fields. Blank-code placeholder rows are
    # deliberately excluded by the symbol predicate.
    templates = (
        ("basi", "金融業",    "91995", "94862", "en"),
        ("bd",   "證券期貨業", "91996", "94863", "mixed"),
        ("fh",   "金控業",    "91999", "94866", "zh"),
        ("ins",  "保險業",    "92000", "94867", "en"),
        ("mim",  "異業",     "92001", "94868", "en"),
    )
    sources = {kind: [spec] for kind, spec in _FINANCIAL.items()}
    for suffix, label, listed_id, otc_id, schema in templates:
        group = f"{label}財報"
        sources["listed_company"].append(Source(f"twse_api_opendata_t187ap06_l_{suffix}",
            f"證交所・上市公司綜合損益表（{label}）", listed_id, "TWSE OpenAPI",
            f"https://openapi.twse.com.tw/v1/opendata/t187ap06_L_{suffix}", "公司代號", "出表日期",
            group, _EPS_FIELD, 120, ("年度", "季別")))
        sources["otc_company"].append(Source(f"tpex_api_mopsfin_t187ap06_o_{suffix}", f"櫃買中心・上櫃公司財報（{label}）",
            otc_id, "TPEx OpenAPI", f"https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap06_O_{suffix}",
            "SecuritiesCompanyCode" if schema == "en" else "公司代號", "出表日期" if schema == "zh" else "Date",
            group, _EPS_FIELD, 120, ("Year", "Season") if schema == "en" else ("年度", "季別")))
    return sources


_FISCAL_TEMPLATES = _sector_sources()


def _date(v):
    s = str(v or "").strip()
    try:
        if re.fullmatch(r"[0-9]{7,8}", s):
            year = int(s[:-4]) + (1911 if len(s) == 7 else 0)
            return date(year, int(s[-4:-2]), int(s[-2:]))
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", s):
            return date.fromisoformat(s)
    except ValueError:
        pass
    return None


def _fiscal_period(values):
    if len(values) == 1:
        v = str(values[0]).strip()
        if re.fullmatch(r"[0-9]{5,6}", v) and 1 <= int(v[-2:]) <= 12:
            return f"{int(v[:-2]) + (1911 if len(v) == 5 else 0):04d}-{v[-2:]}"
    if len(values) == 2:
        y, q = (str(v).strip() for v in values)
        if re.fullmatch(r"[0-9]{3,4}", y) and q in ("1", "2", "3", "4"):
            return f"{int(y) + (1911 if len(y) == 3 else 0):04d}-Q{q}"
    return None


def _value(raw, kind):
    if raw is None or type(raw) is bool:
        return None
    value = str(raw).strip()
    if value == "不適用":
        return _NOT_APPLICABLE  # explicit source statement, distinct from an empty cell
    if not value or value in {"--", "---", "-", "－", "—", "NA", "N/A", "null"}:
        return None
    if kind in ("text", "par"):
        if len(value) > 200 or any(ord(c) < 32 or c in "<>" for c in value):
            return None
        # A stock can have a foreign-currency par value or no par value.
        # Do not coerce to a TWD number. Remove only insignificant trailing zeros.
        return (re.sub(r"([0-9]+\.[0-9]+)", lambda m: m[1].rstrip("0").rstrip("."), value)
                if kind == "par" else value)
    if kind == "id8":
        return value if re.fullmatch(r"[0-9]{8}", value) else None
    if kind == "date":
        d = _date(value)
        return d.isoformat() if d else None
    if not re.fullmatch(r"[+\-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?", value) or len(value) > 32:
        return None
    try:
        n = Decimal(value.replace(",", ""))
        if kind == "integer":
            # JSON/JavaScript cannot exactly represent larger raw integers.
            if n != n.to_integral_value() or n < 0:
                return None
            return int(n) if n <= 2**53 - 1 else str(int(n))
        return float(n)
    except (ValueError, InvalidOperation, OverflowError):
        return None


_CACHE: OrderedDict = OrderedDict()
_LOCK = Lock()


def _projection(raw_root, spec, symbol, day):
    """Cache only bounded rows, never a cutoff decision; every hit is re-fenced."""
    with ParquetSource(raw_root / f"{spec.dataset}.parquet") as snap:
        identity = tuple(snap.before[k] for k in ("device", "inode", "size", "mtime_ns", "ctime_ns"))
        key = (str(snap.path), snap.byte_sha256, identity, spec.dataset, symbol, day)
        with _LOCK:
            if key in _CACHE:
                _CACHE.move_to_end(key)
                return _CACHE[key]
        available = set(snap.schema.names)
        required = {"date", spec.code, spec.issue, "_dataset", "_source", "_downloaded_at_utc", "_url", *spec.period}
        if spec.issue != "date":
            required.update(("_as_of_date", "_payload_sha256"))
        if spec.catalog == "157399":
            required.update(("_data_gov_id", "_resource"))
        if not required <= available:
            raise ValueError("unexpected official schema")
        columns = sorted(required | {f.column for f in spec.fields if f.column in available})
        rows = read_verified_date_projection(snap, start=(day - timedelta(days=spec.lookback-1)).isoformat(),
            end=day.isoformat(), columns=columns, symbol_column=spec.code, symbols={symbol}, prefiltered_symbol=True)
        if rows.num_rows > 4096:
            raise ValueError("ambiguous official symbol observations")
        data = rows.to_pylist()
    with _LOCK:
        _CACHE[key] = data
        if len(_CACHE) > 128:
            _CACHE.popitem(last=False)
    return data


def _receipt(row, spec, session, report):
    """Validate exact dataset, resource/endpoint and event vs receipt clocks."""
    if row["_dataset"] != spec.dataset or row["_source"] != spec.owner:
        return None
    try:
        url = urlsplit(str(row["_url"]))
        expected = urlsplit(spec.endpoint)
        if (url.scheme, url.netloc, url.path) != (expected.scheme, expected.netloc, expected.path) or url.fragment:
            return None
        when = datetime.fromisoformat(str(row["_downloaded_at_utc"]).replace("Z", "+00:00"))
        if when.utcoffset() is None or max(report, session) > when.astimezone(_TZ).date():
            return None
        if spec.issue == "date":
            date_arg = session.strftime("%Y%m%d" if spec.owner == "TWSE" else "%Y/%m/%d")
            if (parse_qs(url.query, max_num_fields=8).get("date") != [date_arg]
                    or when < datetime.combine(session, time(13, 30), _TZ)):
                return None
        elif (url.query or _date(row["_as_of_date"]) != session or not _SHA.fullmatch(str(row["_payload_sha256"]))
              or (spec.catalog == "157399" and (str(row["_data_gov_id"]) != spec.catalog
                                               or row["_resource"] != "resource_0"))):
            return None
        return when.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None


def _read(root, spec, symbol, day, cutoff):
    info = {"source_id": spec.dataset, "source_title": spec.title, "source_catalog_url": spec.link,
            "source_date": None, "observed_at": None, "lookback_days": spec.lookback,
            "status": "no_visible_record"}
    try:
        rows = _projection(root, spec, symbol, day)
    except FileNotFoundError:
        info["status"] = "source_missing"
        return info, None
    except (KeyError, OSError, ValueError, RuntimeError):
        info["status"] = "source_unverified"
        return info, None
    latest, chosen, conflict = None, None, False
    for row in rows:
        session, report = _date(row["date"]), _date(row[spec.issue])
        when = _receipt(row, spec, session, report) if session and report and report <= session <= day else None
        if when is None:
            info["status"] = "invalid_receipt"
            continue
        if when > cutoff:
            if info["status"] != "invalid_receipt":
                info["status"] = "not_observed_by_cutoff"
            continue
        period = _fiscal_period([row[k] for k in spec.period]) if spec.period else None
        if spec.period:
            # Never use an apparently earlier receipt to publish a not-yet-ended fiscal period.
            if not period:
                info["status"] = "invalid_period"
                continue
            year, tail = period.split("-")
            month = int(tail[1:])*3 if tail.startswith("Q") else int(tail)
            if (int(year), month) >= (report.year, report.month):
                info["status"] = "invalid_period"
                continue
        rank = (period or "", report, when)
        decision = tuple(_value(row.get(f.column), f.kind) for f in spec.fields)
        if latest is None or rank > latest:
            latest, chosen, conflict = rank, decision, False
        elif rank == latest and decision != chosen:
            conflict = True
    if latest is not None:
        period, reported, stamp = latest
        info.update(source_date=reported.isoformat(), observed_at=stamp.isoformat())
        if period:
            info["period"] = period
        if conflict:
            info["status"] = "conflicting_observations"
            return info, None
        info["status"] = "available"
    return info, chosen


def build_security_profile(raw_root: Path, *, symbol: str, day: str, now: datetime) -> dict:
    """Resolve identity first, then query only applicable issuer datasets at cutoff."""
    selected = _date(day)
    if (not _SYMBOL.fullmatch(symbol) or selected is None or selected.isoformat() != day
            or now.utcoffset() is None or not 1990 <= selected.year or selected > now.astimezone(_TZ).date()):
        raise ValueError("invalid security research query")
    root = Path(raw_root)
    cutoff = min(now, datetime.combine(selected, time.max, _TZ))
    result = {"schema_version": 1, "symbol": symbol, "as_of_date": day, "status": "unavailable",
              "instrument_type": "unknown", "display_name": None, "fields": [], "sources": [], "missing": []}

    def extend(spec, info, values):
        for field, value in zip(spec.fields, values or (None,) * len(spec.fields), strict=True):
            if value is None or value is _NOT_APPLICABLE:
                reason = (info["status"] if values is None else "not_applicable" if value is _NOT_APPLICABLE
                          else "not_reported" if field.optional else "field_missing")
                result["missing"].append({"key": field.key, "label": field.label, "source_id": spec.dataset,
                    "reason": reason, **({"optional": True} if field.optional else {})})
            else:
                result["fields"].append({"key": field.key, "label": field.label, "value": value, "unit": field.unit,
                    "group": spec.group, **{k: info[k] for k in ("source_id", "source_title", "source_catalog_url",
                    "source_date", "observed_at")}, **({"period": info["period"]} if "period" in info else {})})

    found = []
    for kind, spec in _IDENTITY.items():
        info, values = _read(root, spec, symbol, selected, cutoff)
        result["sources"].append(info)
        if values is not None:
            found.append((kind, spec, info, values))
    contradictory = any(source["status"] == "conflicting_observations" for source in result["sources"])
    if len(found) != 1 or contradictory:
        result["missing"].append({"key": "identity", "label": "證券身分",
            "reason": "conflicting_identity" if found or contradictory else "no_verified_identity"})
        return result
    kind, identity, info, values = found[0]
    result.update(instrument_type=kind, display_name=next((v for v in values[:2] if isinstance(v, str)), None))
    extend(identity, info, values)
    if kind == "listed_etf":
        result["missing"].append({"key": "company_financials", "label": "公司估值、營收及財報", "reason": "not_applicable"})
    else:
        for spec in (_VALUATION[kind], _REVENUE[kind]):
            info, values = _read(root, spec, symbol, selected, cutoff)
            result["sources"].append(info)
            extend(spec, info, values)
        fiscal = [(spec, *_read(root, spec, symbol, selected, cutoff)) for spec in _FISCAL_TEMPLATES[kind]]
        # Companies can switch accounting templates. Prefer the latest fiscal
        # period with native evidence, not the file that happened to arrive
        # latest. Competing templates in that same period are not comparable.
        seen = [item for item in fiscal if item[2] is not None or item[1]["status"] == "conflicting_observations"]
        period = max((item[1]["period"] for item in seen), default=None)
        current = [item for item in seen if item[1]["period"] == period]
        if len(current) == 1:
            spec, info, values = current[0]
            result["sources"].append(info)
            extend(spec, info, values)
        else:
            result["sources"].extend(item[1] for item in (current or fiscal))
            reasons = {item[1]["status"] for item in fiscal}
            reason = "conflicting_fiscal_templates" if current else next(
                (r for r in ("conflicting_observations", "invalid_period", "invalid_receipt", "not_observed_by_cutoff",
                             "source_unverified", "no_visible_record", "source_missing") if r in reasons),
                "no_visible_record")
            result["missing"].append({"key": "basic_eps", "label": _EPS_FIELD[0].label, "reason": reason})
    result["status"] = ("unavailable" if not result["fields"] else "partial" if
                        any(m["reason"] != "not_applicable" and not m.get("optional")
                            for m in result["missing"]) else "available")
    return result
