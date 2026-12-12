"""Observation-axis contracts for named Taiwanese official archive tables.

These are display/filter coordinates, not publication or execution clocks.
The original report labels, snapshot `date`, source stamps, and values remain
unchanged. In particular, an income statement's labelled quarter is *not* a
claim that its reported (possibly year-to-date) EPS is a discrete-quarter EPS.
Unknown tables retain the caller's default axis. Known tables with a broken
native axis never silently substitute the downloader's capture day.
"""
from __future__ import annotations

from datetime import date, datetime
from functools import lru_cache
import re

from .tw_research_archive_extra_axes import additional_observation, additional_time_columns

# Dataset identities, not a fuzzy schema or filename heuristic. The ROC
# "資料年月" field is present in the six native monthly revenue schemas.
_MONTHLY = frozenset({
    "twse_api_opendata_t187ap05_l", "twse_api_opendata_t187ap05_p",
    "tpex_api_mopsfin_t187ap05_o", "tpex_api_mopsfin_t187ap05_oa",
    "tpex_api_mopsfin_t187ap05_ob", "tpex_api_t187ap05_r",
})
_INDUSTRIES = ("ci", "basi", "bd", "fh", "ins", "mim")
_QUARTERLY = frozenset(
    {f"twse_api_opendata_t187ap{form}_{board}_{sector}"
     for form in ("06", "07") for board in ("l", "x") for sector in _INDUSTRIES}
    | {f"tpex_api_mopsfin_t187ap{form}_{board}_{sector}"
       for form in ("06", "07") for board in ("o", "u") for sector in _INDUSTRIES}
    | {f"tpex_api_mopsfin_t187ap06_o_{sector}a" for sector in _INDUSTRIES}
)
_DAY_AXES = {
    "data_gov_tdcc_shareholding_distribution": ("資料日期", "\ufeff資料日期"),
    "tdcc_shareholding_distribution": ("\ufeff資料日期", "資料日期"),
    # Different native vintages/languages coexist across the logical table.
    "taifex_daily_futures": ("Date", "日期"),
    "taifex_large_trader_futures_oi": ("Date", "日期"),
    "twse_etf_fund_basic": ("出表日期",),
    "twse_listed_company_basic": ("出表日期",),
    "tpex_basic_company": ("Date",),
}
_NATIVE_OBSERVED = {
    "physical:etf:sec-companyfacts": ("period_end",),
    "physical:free-public:observations": ("event_ts_utc",),
    "tej:desktop:5450abaff4b4308529ffe772": ("YYMMDD",),
}
_SYMBOL_AXES = {
    "twse_etf_fund_basic": ("基金代號",),
    "twse_listed_company_basic": ("公司代號",),
    "tpex_basic_company": ("SecuritiesCompanyCode",),
    "twse_daily_valuation": ("證券代號",),
    "tpex_daily_valuation": ("股票代號",),
    "tdcc_shareholding_distribution": ("證券代號",),
    "data_gov_tdcc_shareholding_distribution": ("證券代號",),
}
_FM_FUND_REPORTS = frozenset({
    "finmind:sponsor:TaiwanStockActiveETFHolding",
    "finmind:sponsor:TaiwanStockActiveETFHoldingChange",
})
_MONTH = re.compile(r"([0-9]{3,4})[-/]?(0[1-9]|1[0-2])\Z")
_DAY = re.compile(r"([0-9]{3,4})[-/](0?[1-9]|1[0-2])[-/]([0-9]{1,2})\Z")
_BASIC_DAY = re.compile(r"([0-9]{3,4})([0-9]{2})([0-9]{2})\Z")


def _official(dataset):
    return dataset.removeprefix("tw-public:") if isinstance(dataset, str) and dataset.startswith("tw-public:") else None


def time_columns(dataset, schema_names, default):
    """Ordered physical columns to project, never synthetic columns or user paths."""
    names = set(schema_names)
    key = _official(dataset)
    if key in _MONTHLY:
        return ("資料年月",) if "資料年月" in names else ()
    if key in _QUARTERLY:
        pairs = [p for p in (("年度", "季別"), ("Year", "Season")) if set(p) <= names]
        return pairs[0] if len(pairs) == 1 else ()
    if key in _DAY_AXES:
        return tuple(col for col in _DAY_AXES[key] if col in names)
    if dataset in _NATIVE_OBSERVED:
        return tuple(col for col in _NATIVE_OBSERVED[dataset] if col in names)
    if default not in names:
        return additional_time_columns(dataset, names) or ()
    return (default,) if isinstance(default, str) and default in names else ()


def symbol_column(dataset, names):
    """Known instrument axis only; do not confuse an ETF with its component or a futures contract."""
    key = _official(dataset)
    if dataset in _FM_FUND_REPORTS:
        candidates = ("stock_id",)  # component_stock_id is *not* the fund.
    elif key in _MONTHLY or key in _QUARTERLY:
        candidates = ("公司代號", "SecuritiesCompanyCode")
    else:
        candidates = _SYMBOL_AXES.get(key, ())
    matched = [col for col in candidates if col in names]
    return matched[0] if len(matched) == 1 else None


def _label(value):
    if type(value) is int: return str(value) if 0 <= value <= 99999999 else ""
    return value.strip() if isinstance(value, str) and len(value) <= 32 else ""


def _western(year):
    if len(year) == 3 and 1 <= int(year) <= 999:
        return int(year) + 1911
    return int(year) if len(year) == 4 and 1912 <= int(year) <= 9999 else None


@lru_cache(maxsize=2048)
def _fiscal_time(y_or_ym, quarter):
    from .tw_research_history_profile import native_time

    if quarter is None:
        m = _MONTH.fullmatch(y_or_ym)
        if not m: return None
        year = _western(m[1])
        return native_time(f"{year:04d}-{m[2]}") if year is not None else None
    if not re.fullmatch(r"[0-9]{3,4}", y_or_ym) or not re.fullmatch(r"0?[1-4]", quarter):
        return None
    year = _western(y_or_ym)
    return native_time(f"{year:04d}-Q{int(quarter)}") if year is not None else None


@lru_cache(maxsize=2048)
def _dated_label(label):
    from .tw_research_history_profile import native_time

    match = _DAY.fullmatch(label) or _BASIC_DAY.fullmatch(label)
    if not match: return None
    year = _western(match[1])
    if year is None: return None
    try:
        return native_time(date(year, int(match[2]), int(match[3])))
    except ValueError:
        return None


def native_observation(row, columns, *, dataset):
    """Return (begin ordinal, through ordinal, native instant, grain) or None.

    Per-date aliases can coexist but cannot disagree. Only a named native
    period may parse compact ROC numbers; generic source indexes never do.
    """
    from .tw_research_history_profile import native_time

    cols = tuple(columns or ())
    key = _official(dataset)
    if key in _MONTHLY:
        return _fiscal_time(_label(row.get("資料年月")), None) if cols == ("資料年月",) else None
    if key in _QUARTERLY:
        if cols not in (("年度", "季別"), ("Year", "Season")): return None
        return _fiscal_time(_label(row.get(cols[0])), _label(row.get(cols[1])))
    if key in _DAY_AXES:
        if not cols or not set(cols) <= set(_DAY_AXES[key]): return None
        found = None
        for col in cols:
            val = row.get(col)
            if val is None or isinstance(val,str) and val.strip() in ("","-","--","－","—"):
                continue
            parsed = native_time(val) if isinstance(val, (date,datetime)) else _dated_label(_label(val))
            if parsed is None or found is not None and found != parsed: return None
            found = parsed
        return found
    if dataset in _NATIVE_OBSERVED and cols != _NATIVE_OBSERVED[dataset]:
        return None
    if cols and dataset not in _NATIVE_OBSERVED and additional_time_columns(dataset, cols)==cols:
        return additional_observation(row, cols, dataset=dataset)
    return native_time(row.get(cols[0]), dataset=dataset, field=cols[0]) if len(cols) == 1 else None
