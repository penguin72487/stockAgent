from __future__ import annotations

import argparse
from calendar import monthrange
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor, wait
from contextlib import contextmanager
import csv
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import hashlib
import html
import io
from itertools import islice, zip_longest
import json
from multiprocessing import get_context
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import parse_qsl, quote, urlparse
import zipfile
import xml.etree.ElementTree as ET

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import polars as pl
try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import read_parquet as read_source_parquet
from stockagent.data.working_parquet import path_exists, source_is_file, source_name
from stockagent.data import parquet_io as pq
from stockagent.data.working_parquet import (
    SourceWorkingCapacityDeferred, collect_parquet, polars_schema, read_frame, source_exists, write_working_parquet,
)
from stockagent.data.partitioned_parquet import resolve_source
import requests
from bs4 import BeautifulSoup
from tqdm import tqdm
from urllib3.exceptions import InsecureRequestWarning

try:
    from downloader.common import (
        RateLimitWaitCancelled,
        SharedRateLimiter,
        describe_rate_limit,
        provider_rate_limit,
        resolve_end_date,
        resolve_request_interval,
        run_parallel_tasks,
    )
    from downloader.operation_timing import OperationTiming
    from downloader.tw_public_contract import DAILY_CLOSE_OPTIONAL_DATASETS
except ImportError:  # pragma: no cover - direct script execution from downloader/
    from common import (
        RateLimitWaitCancelled,
        SharedRateLimiter,
        describe_rate_limit,
        provider_rate_limit,
        resolve_end_date,
        resolve_request_interval,
        run_parallel_tasks,
    )
    from operation_timing import OperationTiming
    from tw_public_contract import DAILY_CLOSE_OPTIONAL_DATASETS


DATA_GOV_DATASET_API = "https://data.gov.tw/api/v2/rest/dataset/{dataset_id}"


def customs_publisher_requires_verified_tls(url: str) -> bool:
    """6053 must come from an authenticated catalogue and resource transport."""
    parsed = urlparse(url)
    return (parsed.hostname == "opendata.customs.gov.tw"
            or (parsed.hostname == "data.gov.tw" and parsed.path == "/api/v2/rest/dataset/6053"))
GCIS_CATALOG_URL = "https://data.gcis.nat.gov.tw/od/datacategory"
GCIS_DETAIL_URL = "https://data.gcis.nat.gov.tw/od/detail?oid={oid}"
GCIS_FILE_URL = "https://data.gcis.nat.gov.tw/od/file?oid={oid}"
FSC_CATALOG_URL = "https://stat.fsc.gov.tw/api/v1/public/datasets"
FSC_EXPORT_URL = FSC_CATALOG_URL + "/{identifier}/export"
TWSE_DAY_TRADE_OPENAPI_URL = "https://openapi.twse.com.tw/v1/exchangeReport/TWTB4U"
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36 stockAgent/1.0"
)
DATE_COLUMN = "date"
RESOURCE_JSON_TABLE_PARSER_CONTRACT_VERSION = 1
ROC_DATE_PATTERN = re.compile(r"^\d{2,3}/\d{1,2}/\d{1,2}$")
HTML_TAG_PATTERN = re.compile(r"<[^>]+>")
HTML_ROW_START_PATTERN = re.compile(r"<tr\b[^>]*>", re.IGNORECASE)
HTML_CELL_START_PATTERN = re.compile(r"<td\b[^>]*>", re.IGNORECASE)
HTML_ROW_CAPTURE_PATTERN = re.compile(r"<tr\b(?P<attrs>[^>]*)>", re.IGNORECASE)
HTML_CELL_CAPTURE_PATTERN = re.compile(r"<td\b(?P<attrs>[^>]*)>", re.IGNORECASE)
SAFE_NAME_PATTERN = re.compile(r"[^A-Za-z0-9_.-]+")
_HTTP_LOCAL = threading.local()
_RATE_LIMITER: SharedRateLimiter | None = None
_YUANTA_ETF_LIMITER: SharedRateLimiter | None = None
_YUANTA_ETF_HOST = "etfapi.yuantaetfs.com"
_RATE_LIMITER_LOCK = threading.Lock()
_JOURNAL_LOCK = threading.Lock()
_OPERATION_LOG_LOCK = threading.Lock()
OPERATION_TIMING_CONTRACT = "tw_public_dataset_operation_timing_v1"
OPERATION_TIMING_PREFIX = "[tw-public:operation-timing] "
_TPEX_SESSION_CACHE_LOCK = threading.Lock()
_TPEX_SESSION_CACHE: dict[
    tuple[str, int, int, int, int],
    tuple[date, date, frozenset[date], str | None, str | None],
] = {}
_TAIEX_SESSION_CACHE_LOCK = threading.Lock()
_TAIEX_SESSION_CACHE: dict[
    tuple[str, int, int, str, int, int, str],
    tuple[date, date, frozenset[date], str],
] = {}


def _http_session() -> requests.Session:
    session = getattr(_HTTP_LOCAL, "session", None)
    if session is None:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=64, pool_maxsize=64)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _HTTP_LOCAL.session = session
    return session


def _discard_http_session() -> None:
    """Drop this worker's keep-alive connection after an unsafe HTTP 200."""

    session = getattr(_HTTP_LOCAL, "session", None)
    if session is None:
        return
    delattr(_HTTP_LOCAL, "session")
    session.close()


@dataclass(frozen=True, slots=True)
class DatasetSpec:
    name: str
    kind: str
    source: str
    description: str
    tags: tuple[str, ...]
    url: str | None = None
    url_template: str | None = None
    data_gov_id: str | None = None
    date_format: str = "%Y%m%d"
    start_date: str | None = None
    request_params: tuple[tuple[str, str], ...] = ()
    table_mode: str = "all"
    output_mode: str = "merge"


@dataclass(slots=True)
class DownloadResult:
    dataset: str
    status: str
    rows: int
    output_path: str | None
    message: str | None = None
    raw_path: str | None = None
    requested_dates: int = 0
    fetched_dates: int = 0
    skipped_dates: int = 0
    empty_dates: int = 0
    failed_dates: int = 0
    missing_dates_before: int = 0
    missing_dates_after: int = 0
    coverage_complete: bool | None = None
    source_unavailable_dates: int = 0


@dataclass(slots=True)
class HistoricalDateResult:
    day: date
    url: str
    frame: pl.DataFrame
    raw_path: str | None = None
    error: str | None = None
    http_status: int | None = None
    content_type: str | None = None
    content_length: int | None = None
    body_sha256: str | None = None
    body_snippet: str | None = None
    response_attempts: int = 0
    source_unavailable_reason: str | None = None


class HistoricalResponseError(RuntimeError):
    """An HTTP-success response that is unsafe to accept as historical data."""


@dataclass(slots=True)
class HistoricalDownloadPlan:
    start: date
    end: date
    dates: list[date]
    all_weekdays: set[date]
    existing_dates: set[date]
    confirmed_empty_dates: set[date]
    suspicious_dates: set[date]
    missing_before: set[date]
    replace_output: bool
    state: dict[str, Any]


@dataclass(slots=True)
class HistoricalResumeCache:
    cache_key: str
    journal_path: Path
    partial_path: Path
    data_dates: set[date]
    empty_dates: set[date]


MODE_ALIASES = {
    "full": "repair",
    "daily-update": "daily",
    "from-zero": "rebuild",
}
DOWNLOAD_MODES = ("rebuild", "repair", "daily", "list", *MODE_ALIASES)
COVERAGE_STATE_SCHEMA_VERSION = 1
HISTORICAL_JOURNAL_SCHEMA_VERSION = 1
# Latest parser contract and the safe default for a newly added historical
# dataset. Bump only the affected entries below when a parser change is scoped
# to one exchange; otherwise unrelated durable journals would stop resuming.
HISTORICAL_PARSER_CONTRACT_VERSION = 11
HISTORICAL_PARSER_CONTRACT_VERSION_BY_DATASET = {
    # v5 accepted holiday responses whose selected-table title had been
    # rewritten to the requested date while the rows were stale. v6 bound both
    # datasets to the verified TAIEX session calendar, but a measured rebuild
    # still found retitled stale payloads on real sessions: 18 daily-OHLCV
    # dates and 7 market-index dates. v7 requires the selected-table title,
    # top-level payload.date, and any supplied params.date to declare the
    # requested date, so old v6 partials are quarantined and only invalid raw
    # receipts are refetched.
    "twse_daily_ohlcv": 7,
    "twse_market_index": 7,
    "twse_margin_balance": 5,
    "twse_institutional_trades": 5,
    "twse_daily_valuation": 5,
    # Point-in-time day-trade membership is a daily exchange rule, not a
    # current-list snapshot.  v1 binds the selected table and top-level date,
    # validates unique symbols, and rejects unknown sell-first suspension
    # markers instead of guessing their meaning. v2 additionally rejects
    # truncated rows and a declared table total that differs from the payload,
    # so a missing sell-first marker or partial member list cannot become an
    # implicit permission/denial downstream. v3 accepts the official pre-open
    # table title "當日沖銷交易標的" as well as the longer post-close title;
    # the selected-table title and top-level payload date remain independently
    # bound to the requested session. v4 canonicalizes whitespace inside the
    # official sell-first header because the pre-open payload inserts a newline
    # in that field name without changing its meaning. v5 adds the official
    # TWSE OpenAPI current-session schema as the latency-sensitive pre-open
    # source while retaining the dated rwd endpoint for historical sessions.
    "twse_day_trade_eligibility": 5,
    # v6 treated two real TPEx OHLCV HTML generations as the same layout and
    # silently shifted their price/volume columns. v7 separated the layouts,
    # but missed three corporate-action rows whose split direction cell is
    # blank. v8 identifies the generation by its close/status cell. v9 retains
    # every available quote/statistics field and removes historical limit-price
    # glyphs from numeric price cells. v10 accepts only isolated, permanently
    # damaged security names (with row provenance), validates every other cell,
    # and recognizes the official zero-trade average-note sentinel plus the
    # exact legacy styled ROC-date header. v11 losslessly recovers the three
    # corporate-action labels whose surviving CP950 byte pattern is unique and
    # records row-level recovery provenance; every unknown damaged token still
    # fails closed. v12 propagates receipt-level replacement-byte evidence to
    # every security name in that receipt.  CP950 can otherwise re-pair the
    # injected EF BF BD bytes into plausible CJK text that evades a rendered-
    # character check even though the original name is unrecoverable.
    "tpex_daily_ohlcv": 12,
    # v7 records the official 2007-06-01..2008-09-29 backend archive gap
    # only through per-session immutable explicit-no-data receipts. v8 adds
    # the 2004-10-19 onward 16-cell archive generation and its exact standalone
    # styled ROC-date header without weakening response-date binding.
    "tpex_margin_balance": 8,
    "tpex_institutional_trades": 6,
    # v7 recognizes the official labeled ROC date used by the 2004--2006
    # valuation archive (for example ``交易日期:94年08月08日``).
    "tpex_daily_valuation": 7,
    "tpex_day_trade_eligibility": 2,
}
TW_PUBLIC_WAF_COOLDOWN_SECONDS = 30.0
NO_DATA_STATUS_MARKERS = (
    "沒有符合條件",
    "查無資料",
    "無資料",
    "no data",
)


def _confirmed_daily_publication_lag(message: str) -> bool:
    """Only an explicit official no-data response may be called publication lag.

    A timeout, malformed JSON, access challenge, or parser failure may occur
    after publication and must remain a blocking source error until verified.
    """

    text = str(message).lower()
    if "not valid json" in text or "did not explicitly report no data" in text:
        return False
    return "returned no rows on a validated open session" in text or (
        "returned no rows on a verified open session" in text
        or any(marker.lower() in text for marker in NO_DATA_STATUS_MARKERS)
    )
OHLCV_REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "twse_daily_ohlcv": (
        "證券代號",
        "成交股數",
        "開盤價",
        "最高價",
        "最低價",
        "收盤價",
    ),
    "tpex_daily_ohlcv": ("代號", "成交股數", "開盤", "最高", "最低", "收盤"),
}
OHLCV_SYMBOL_COLUMNS = {
    "twse_daily_ohlcv": "證券代號",
    "tpex_daily_ohlcv": "代號",
}
TPEX_OFFICIAL_CALENDAR_DATASET = "tpex_daily_ohlcv"
DAILY_SUPERSEDED_DATASETS = {
    # Both endpoints publish the same TDCC tier-distribution dataset. The
    # openapi-t host is materially less reliable and can consume minutes of
    # retries, while data.gov.tw resolves the maintained canonical resource.
    # Keep both for rebuild/repair cross-checks, but use the maintained mirror
    # for latency-sensitive daily refreshes.
    "tdcc_shareholding_distribution": "data_gov_tdcc_shareholding_distribution",
}
TAIEX_SESSION_CALENDAR_DATASET = "twse_taiex_ohlc"
TAIEX_SESSION_CALENDAR_SUMMARY_SCHEMA_VERSION = 1
TAIEX_SESSION_CALENDAR_REQUIRED_COLUMNS = (
    "date",
    "opening_index",
    "highest_index",
    "lowest_index",
    "closing_index",
    "_dataset",
    "_source",
    "_source_product",
)
TPEX_SESSION_DEPENDENT_DATASETS = frozenset(
    {
        "tpex_margin_balance",
        "tpex_institutional_trades",
        "tpex_daily_valuation",
        "tpex_day_trade_eligibility",
    }
)
DAY_TRADE_ELIGIBILITY_DATASETS = frozenset(
    {
        "twse_day_trade_eligibility",
        "tpex_day_trade_eligibility",
    }
)
TPEX_KNOWN_SOURCE_UNAVAILABLE_RANGES: dict[
    str,
    tuple[tuple[date, date, str], ...],
] = {}
# Do not turn a previously observed empty response into a permanent archive
# gap.  The TPEx margin endpoint was verified again on 2026-09-16 and returned
# 409 rows for 2007-06-01 and 412 rows for 2008-09-26, both inside the old
# hard-coded 331-session "gap".  Old empty receipts remain for provenance but
# are no longer allowed to satisfy coverage or suppress a repair request.
TPEX_LEGACY_HTML_RESPONSE_KINDS = frozenset(
    {
        "tpex_margin_archive_html",
        "tpex_institutional_archive_html",
        "tpex_valuation_archive_html",
    }
)
TWSE_ODDLOT_REPORTS = {
    "twse_intraday_oddlot": ("TWTC7U", "盤中零股交易行情單", "2020-10-26"),
    "twse_after_hours_oddlot": ("TWT53U", "盤後零股交易行情單", "2004-12-24"),
}
TWSE_ODDLOT_TOTAL_COLUMNS = ("成交股數", "成交筆數", "成交金額")
HISTORICAL_REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    **{name: ("證券代號", "證券名稱", *TWSE_ODDLOT_TOTAL_COLUMNS) for name in TWSE_ODDLOT_REPORTS},
    "twse_day_trade_eligibility": (
        "證券代號",
        "證券名稱",
    ),
    "tpex_day_trade_eligibility": (
        "證券代號",
        "證券名稱",
    ),
    "tpex_margin_balance": (
        "代號",
        "名稱",
        "前資餘額(張)",
        "資買",
        "資賣",
        "資餘額",
        "前券餘額(張)",
        "券賣",
        "券買",
        "券餘額",
    ),
    "tpex_institutional_trades": (
        "代號",
        "名稱",
        "外資及陸資淨買股數",
        "投信淨買股數",
        "自營淨買股數",
        "三大法人買賣超股數",
    ),
    "tpex_daily_valuation": (
        "股票代號",
        "公司名稱",
        "本益比",
        "殖利率(%)",
        "股價淨值比",
    ),
}
HISTORICAL_SYMBOL_COLUMNS = {
    **OHLCV_SYMBOL_COLUMNS,
    **{name: "證券代號" for name in TWSE_ODDLOT_REPORTS},
    "twse_day_trade_eligibility": "證券代號",
    "tpex_day_trade_eligibility": "證券代號",
    "tpex_margin_balance": "代號",
    "tpex_institutional_trades": "代號",
    "tpex_daily_valuation": "股票代號",
}
TWSE_ODDLOT_PROOF_SPECS = {
    name: DatasetSpec(name=name, kind="historical_json_table", source="TWSE",
        description=f"Official dated {report} for regular-session nontrade reconciliation only.",
        tags=("oddlot-proof",), start_date=start, table_mode=f"title_contains:{title}",
        url_template=(f"https://www.twse.com.tw/rwd/zh/afterTrading/{report}"
                      "?date={date}&type=ALLBUT0999&response=json"))
    for name, (report, title, start) in TWSE_ODDLOT_REPORTS.items()
}
TPEX_INSTITUTIONAL_GROUPED_SOURCE_FIELDS = (
    "代號",
    "名稱",
    *(("買進股數", "賣出股數", "買賣超股數") * 7),
    "三大法人買賣超股數合計",
)
TPEX_INSTITUTIONAL_GROUPED_CANONICAL_FIELDS = (
    "代號",
    "名稱",
    "外資及陸資(不含外資自營商)買股數",
    "外資及陸資(不含外資自營商)賣股數",
    "外資及陸資(不含外資自營商)淨買股數",
    "外資自營商買股數",
    "外資自營商賣股數",
    "外資自營商淨買股數",
    "外資及陸資買股數",
    "外資及陸資賣股數",
    "外資及陸資淨買股數",
    "投信買進股數",
    "投信賣出股數",
    "投信淨買股數",
    "自營商(自行買賣)買股數",
    "自營商(自行買賣)賣股數",
    "自營商(自行買賣)淨買股數",
    "自營商(避險)買股數",
    "自營商(避險)賣股數",
    "自營商(避險)淨買股數",
    "自營商買股數",
    "自營商賣股數",
    "自營淨買股數",
    "三大法人買賣超股數",
)


HISTORICAL_DAILY_DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="twse_daily_ohlcv",
        kind="historical_json_table",
        source="TWSE",
        description="TWSE listed daily OHLCV from official historical MI_INDEX JSON.",
        tags=("twse", "price", "liquidity", "daily", "historical"),
        url_template=(
            "https://wwwc.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
            "?date={date}&type=ALLBUT0999&response=json"
        ),
        date_format="%Y%m%d",
        start_date="2004-02-11",
        table_mode="title_contains:每日收盤行情",
    ),
    DatasetSpec(
        name="twse_market_index",
        kind="historical_json_table",
        source="TWSE",
        description="TWSE market index tables from official historical MI_INDEX JSON.",
        tags=("twse", "index", "market", "daily", "historical"),
        url_template=(
            "https://wwwc.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
            "?date={date}&type=IND&response=json"
        ),
        date_format="%Y%m%d",
        start_date="2009-01-05",
        table_mode="title_contains:指數",
    ),
    DatasetSpec(
        name="twse_margin_balance",
        kind="historical_json_table",
        source="TWSE",
        description="TWSE margin and short balance from official historical MI_MARGN JSON.",
        tags=("twse", "chip", "margin", "daily", "historical"),
        url_template=(
            "https://wwwc.twse.com.tw/rwd/zh/marginTrading/MI_MARGN"
            "?date={date}&selectType=ALL&response=json"
        ),
        date_format="%Y%m%d",
        start_date="2001-01-01",
        table_mode="title_contains:融資融券彙總",
    ),
    DatasetSpec(
        name="twse_institutional_trades",
        kind="historical_json_table",
        source="TWSE",
        description="TWSE three major institutional investors by stock from official T86 JSON.",
        tags=("twse", "chip", "institutional", "daily", "historical"),
        url_template=(
            "https://wwwc.twse.com.tw/rwd/zh/fund/T86"
            "?date={date}&selectType=ALLBUT0999&response=json"
        ),
        date_format="%Y%m%d",
        start_date="2012-05-02",
    ),
    DatasetSpec(
        name="twse_daily_valuation",
        kind="historical_json_table",
        source="TWSE",
        description="TWSE daily dividend yield, PE, and PB by stock.",
        tags=("twse", "fundamental", "valuation", "daily", "historical"),
        url_template=(
            "https://wwwc.twse.com.tw/rwd/zh/afterTrading/BWIBBU_d"
            "?date={date}&selectType=ALL&response=json"
        ),
        date_format="%Y%m%d",
        start_date="2005-09-02",
    ),
    DatasetSpec(
        name="twse_day_trade_eligibility",
        kind="historical_json_table",
        source="TWSE",
        description=(
            "TWSE point-in-time cash day-trade eligible securities and "
            "sell-first suspension markers."
        ),
        tags=("twse", "execution", "day-trade", "daily", "historical"),
        url_template=(
            "https://wwwc.twse.com.tw/rwd/zh/dayTrading/TWTB4U"
            "?date={date}&selectType=All&response=json"
        ),
        date_format="%Y%m%d",
        start_date="2014-01-06",
        table_mode="title_contains:當日沖銷交易標的",
    ),
    DatasetSpec(
        name="tpex_daily_ohlcv",
        kind="historical_json_table",
        source="TPEx",
        description="TPEx mainboard daily OHLCV from official historical JSON.",
        tags=("tpex", "price", "liquidity", "daily", "historical"),
        url_template=(
            "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc"
            "?date={date}&type=EW&response=json"
        ),
        date_format="%Y/%m/%d",
        start_date="2003-08-01",
    ),
    DatasetSpec(
        name="tpex_margin_balance",
        kind="historical_json_table",
        source="TPEx",
        description="TPEx margin and short balance from official historical JSON.",
        tags=("tpex", "chip", "margin", "daily", "historical"),
        url_template=(
            "https://www.tpex.org.tw/www/zh-tw/margin/balance?date={date}&response=json"
        ),
        date_format="%Y/%m/%d",
        start_date="2003-08-01",
        table_mode="title_contains:上櫃股票融資融券餘額",
    ),
    DatasetSpec(
        name="tpex_institutional_trades",
        kind="historical_json_table",
        source="TPEx",
        description="TPEx three major institutional investors by stock.",
        tags=("tpex", "chip", "institutional", "daily", "historical"),
        url_template=(
            "https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade"
            "?date={date}&type=Daily&sect=EW&response=json"
        ),
        date_format="%Y/%m/%d",
        start_date="2004-06-01",
        table_mode="title_contains:三大法人買賣明細資訊",
    ),
    DatasetSpec(
        name="tpex_daily_valuation",
        kind="historical_json_table",
        source="TPEx",
        description="TPEx daily dividend yield, PE, and PB by stock.",
        tags=("tpex", "fundamental", "valuation", "daily", "historical"),
        url_template=(
            "https://www.tpex.org.tw/www/zh-tw/afterTrading/peQryDate"
            "?date={date}&response=json"
        ),
        date_format="%Y/%m/%d",
        start_date="2003-08-01",
    ),
    DatasetSpec(
        name="tpex_day_trade_eligibility",
        kind="historical_json_table",
        source="TPEx",
        description=(
            "TPEx point-in-time cash day-trade eligible securities and "
            "sell-first suspension markers."
        ),
        tags=("tpex", "execution", "day-trade", "daily", "historical"),
        url_template=(
            "https://www.tpex.org.tw/www/zh-tw/intraday/list?date={date}&code="
        ),
        date_format="%Y/%m/%d",
        start_date="2014-01-06",
        table_mode="title_contains:現股當沖交易標的",
    ),
)


DELISTED_DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="twse_delisted_company",
        kind="delisted_history",
        source="TWSE OpenAPI",
        description="TWSE official historical delisted-company records.",
        tags=("twse", "company", "delisted", "universe", "historical"),
        url="https://openapi.twse.com.tw/v1/company/suspendListingCsvAndHtml",
        start_date="2001-01-01",
    ),
    DatasetSpec(
        name="tpex_delisted_company",
        kind="delisted_history",
        source="TPEx",
        description="TPEx official historical delisted-company records.",
        tags=("tpex", "company", "delisted", "universe", "historical"),
        url="https://www.tpex.org.tw/www/zh-tw/company/deListed",
        start_date="1994-01-01",
    ),
)


# First-principles subset for a daily stock model. These are point-in-time
# company/fundamental/ownership/lifecycle/shorting/index inputs. Intraday ranks,
# broker leaderboards, warrants, bonds, gold, funds, and auction-frequency-only
# feeds are intentionally excluded.
TWSE_MODEL_USEFUL_PATHS: tuple[tuple[str, str], ...] = (
    ("company/applylistingForeign", "lifecycle"),
    ("company/applylistingLocal", "lifecycle"),
    ("company/newlisting", "lifecycle"),
    ("opendata/t187ap02_L", "ownership"),
    ("opendata/t187ap05_L", "fundamental"),
    ("opendata/t187ap08_L", "ownership"),
    ("opendata/t187ap09_L", "ownership"),
    ("opendata/t187ap10_L", "ownership"),
    ("opendata/t187ap11_L", "ownership"),
    ("opendata/t187ap12_L", "ownership"),
    ("opendata/t187ap13_L", "ownership"),
    ("opendata/t187ap22_L", "event"),
    ("opendata/t187ap23_L", "event"),
    ("opendata/t187ap24_L", "event"),
    ("opendata/t187ap25_L", "event"),
    ("opendata/t187ap26_L", "lifecycle"),
    ("opendata/t187ap27_L", "lifecycle"),
    ("opendata/t187ap15_L", "fundamental"),
    ("opendata/t187ap16_L", "fundamental"),
    ("opendata/t187ap17_L", "fundamental"),
    ("opendata/t187ap31_L", "fundamental"),
    ("SBL/TWT96U", "shorting"),
    ("exchangeReport/BFI84U", "shorting"),
    ("exchangeReport/MI_MARGN", "shorting"),
    ("exchangeReport/TWT84U", "market_rule"),
    ("exchangeReport/TWT85U", "lifecycle"),
    ("exchangeReport/TWT88U", "market_rule"),
    ("exchangeReport/TWTAWU", "lifecycle"),
    ("fund/MI_QFIIS_cat", "ownership"),
    ("fund/MI_QFIIS_sort_20", "ownership"),
    ("holidaySchedule/holidaySchedule", "calendar"),
    ("opendata/twtazu_od", "market_state"),
    ("indicesReport/FRMSA", "index"),
    ("indicesReport/MFI94U", "index"),
    ("indicesReport/MI_5MINS_HIST", "index"),
    ("indicesReport/TAI50I", "index"),
    *tuple(
        (f"opendata/t187ap06_L_{suffix}", "fundamental")
        for suffix in ("basi", "bd", "ci", "fh", "ins", "mim")
    ),
    *tuple(
        (f"opendata/t187ap07_L_{suffix}", "fundamental")
        for suffix in ("basi", "bd", "ci", "fh", "ins", "mim")
    ),
)

TPEX_MODEL_USEFUL_PATHS: tuple[tuple[str, str], ...] = (
    ("mopsfin_t187ap02_O", "ownership"),
    ("mopsfin_t187ap04_O", "event"),
    ("mopsfin_t187ap05_O", "fundamental"),
    ("mopsfin_t187ap05_OA", "fundamental"),
    ("mopsfin_t187ap05_OB", "fundamental"),
    ("mopsfin_t187ap08_O", "ownership"),
    ("mopsfin_t187ap09_O", "ownership"),
    ("mopsfin_t187ap10_O", "ownership"),
    ("mopsfin_t187ap11_O", "ownership"),
    ("mopsfin_t187ap12_O", "ownership"),
    ("mopsfin_t187ap13_O", "ownership"),
    ("mopsfin_t187ap22_O", "event"),
    ("mopsfin_t187ap23_O", "event"),
    ("mopsfin_t187ap24_O", "event"),
    ("mopsfin_t187ap25_O", "event"),
    ("mopsfin_t187ap26_O", "lifecycle"),
    ("mopsfin_t187ap27_O", "lifecycle"),
    ("mopsfin_t187ap15_O", "fundamental"),
    ("mopsfin_t187ap16_O", "fundamental"),
    ("mopsfin_187ap17_O", "fundamental"),
    ("mopsfin_t187ap31_O", "fundamental"),
    ("tpex_3insti_dealer_trading", "flow"),
    ("tpex_3insti_qfii", "ownership"),
    ("tpex_3insti_qfii_industry", "ownership"),
    ("tpex_3insti_qfii_trading", "flow"),
    ("tpex_3insti_summary", "flow"),
    ("tpex_3insti_trading", "flow"),
    ("tpex_ceil_non_trading", "market_rule"),
    ("tpex_cmode", "lifecycle"),
    ("tpex_esb_applicant_companies", "lifecycle"),
    ("tpex_exright_daily", "corporate_action"),
    ("tpex_exright_prepost", "corporate_action"),
    ("tpex_ipo_no_limit", "market_rule"),
    ("tpex_margin_sbl", "shorting"),
    ("tpex_margin_trading_adjust", "shorting"),
    ("tpex_margin_trading_margin_mark", "shorting"),
    ("tpex_margin_trading_margin_used", "shorting"),
    ("tpex_margin_trading_marginspot", "shorting"),
    ("tpex_margin_trading_short_sell", "shorting"),
    ("tpex_margin_trading_term", "shorting"),
    ("tpex_short_sell", "shorting"),
    ("tpex_spendi_history", "lifecycle"),
    ("tpex_spendi_today", "lifecycle"),
    ("tpex_index", "index"),
    ("tpex_index_consti", "index"),
    ("tpex_reward_index", "index"),
    ("tpex50_index", "index"),
    ("tpex50_constituents", "index"),
    ("tpex200_constituents", "index"),
    ("tphd_index", "index"),
    ("tphd_constituents", "index"),
    *tuple(
        (f"mopsfin_t187ap06_O_{suffix}", "fundamental")
        for suffix in (
            "basi",
            "basiA",
            "bd",
            "bdA",
            "ci",
            "ciA",
            "fh",
            "fhA",
            "ins",
            "insA",
            "mim",
            "mimA",
        )
    ),
    *tuple(
        (f"mopsfin_t187ap07_O_{suffix}", "fundamental")
        for suffix in ("basi", "bd", "ci", "fh", "ins", "mim")
    ),
)


def _api_dataset_name(source: str, path: str) -> str:
    return f"{source}_api_{SAFE_NAME_PATTERN.sub('_', path).strip('_').lower()}"


MODEL_USEFUL_SNAPSHOT_DATASETS: tuple[DatasetSpec, ...] = tuple(
    DatasetSpec(
        name=_api_dataset_name("twse", path),
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description=f"Daily point-in-time snapshot of TWSE {group} endpoint {path}.",
        tags=("twse", "model_useful", group, "snapshot"),
        url=f"https://openapi.twse.com.tw/v1/{path}",
    )
    for path, group in TWSE_MODEL_USEFUL_PATHS
) + tuple(
    DatasetSpec(
        name=_api_dataset_name("tpex", path),
        kind="snapshot_url",
        source="TPEx OpenAPI",
        description=f"Daily point-in-time snapshot of TPEx {group} endpoint {path}.",
        tags=("tpex", "model_useful", group, "snapshot"),
        url=f"https://www.tpex.org.tw/openapi/v1/{path}",
    )
    for path, group in TPEX_MODEL_USEFUL_PATHS
)


SNAPSHOT_OPEN_DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="twse_listed_company_basic",
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description="Listed company basic information.",
        tags=("twse", "mops", "universe", "fundamental", "snapshot"),
        url="https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
    ),
    DatasetSpec(
        name="twse_listed_dividend",
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description="Listed company dividend distribution.",
        tags=("twse", "mops", "fundamental", "dividend", "snapshot"),
        url="https://openapi.twse.com.tw/v1/opendata/t187ap45_L",
    ),
    DatasetSpec(
        name="twse_listed_material_info",
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description="Listed company daily material information.",
        tags=("twse", "mops", "event", "material", "snapshot"),
        url="https://openapi.twse.com.tw/v1/opendata/t187ap04_L",
    ),
    DatasetSpec(
        name="twse_ex_dividend_preview",
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description="Listed stock ex-right/ex-dividend preview.",
        tags=("twse", "event", "dividend", "snapshot"),
        url="https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL",
    ),
    DatasetSpec(
        name="twse_notice_stock",
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description="TWSE current announced attention stocks.",
        tags=("twse", "event", "attention", "snapshot"),
        url="https://openapi.twse.com.tw/v1/announcement/notice",
    ),
    DatasetSpec(
        name="twse_disposal_stock",
        kind="snapshot_url",
        source="TWSE OpenAPI",
        description="TWSE current disposal stocks.",
        tags=("twse", "event", "disposal", "snapshot"),
        url="https://openapi.twse.com.tw/v1/announcement/punish",
    ),
    DatasetSpec(
        name="tpex_basic_company",
        kind="snapshot_url",
        source="TPEx OpenAPI",
        description="TPEx mainboard company basic information.",
        tags=("tpex", "mops", "universe", "fundamental", "snapshot"),
        url="https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
    ),
    DatasetSpec(
        name="tpex_dividend",
        kind="snapshot_url",
        source="TPEx OpenAPI",
        description="TPEx dividend distribution approved by board.",
        tags=("tpex", "mops", "fundamental", "dividend", "snapshot"),
        url="https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap39_O",
    ),
    DatasetSpec(
        name="tpex_attention_stock",
        kind="snapshot_url",
        source="TPEx OpenAPI",
        description="TPEx current attention stock information.",
        tags=("tpex", "event", "attention", "snapshot"),
        url="https://www.tpex.org.tw/openapi/v1/tpex_trading_warning_information",
    ),
    DatasetSpec(
        name="tpex_disposal_stock",
        kind="snapshot_url",
        source="TPEx OpenAPI",
        description="TPEx current disposal securities information.",
        tags=("tpex", "event", "disposal", "snapshot"),
        url="https://www.tpex.org.tw/openapi/v1/tpex_disposal_information",
    ),
    DatasetSpec(
        name="taifex_daily_futures",
        kind="snapshot_url",
        source="TAIFEX OpenAPI",
        description="TAIFEX daily futures market report.",
        tags=("taifex", "futures", "regime", "daily", "snapshot"),
        url="https://openapi.taifex.com.tw/v1/DailyMarketReportFut",
    ),
    DatasetSpec(
        name="taifex_daily_options",
        kind="snapshot_url",
        source="TAIFEX OpenAPI",
        description="TAIFEX daily options market report.",
        tags=("taifex", "options", "regime", "daily", "snapshot"),
        url="https://openapi.taifex.com.tw/v1/DailyMarketReportOpt",
    ),
    DatasetSpec(
        name="taifex_institutional_total",
        kind="snapshot_url",
        source="TAIFEX OpenAPI",
        description="TAIFEX three major institutional traders, total table by date.",
        tags=("taifex", "institutional", "regime", "daily", "snapshot"),
        url="https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersGeneralBytheDate",
    ),
    DatasetSpec(
        name="taifex_large_trader_futures_oi",
        kind="snapshot_url",
        source="TAIFEX OpenAPI",
        description="TAIFEX large trader futures open interest.",
        tags=("taifex", "open_interest", "regime", "daily", "snapshot"),
        url="https://openapi.taifex.com.tw/v1/OpenInterestOfLargeTradersFutures",
    ),
    DatasetSpec(
        name="taifex_final_settlement_price",
        kind="snapshot_url",
        source="TAIFEX OpenAPI",
        description="TAIFEX final settlement prices.",
        tags=("taifex", "settlement", "regime", "snapshot"),
        url="https://openapi.taifex.com.tw/v1/FinalSettlementPrice",
    ),
    DatasetSpec(
        name="tdcc_shareholding_distribution",
        kind="snapshot_url",
        source="TDCC OpenAPI",
        description="TDCC shareholding distribution by tier.",
        tags=("tdcc", "ownership", "shareholding", "snapshot"),
        url="https://openapi-t.tdcc.com.tw/v1/opendata/1-5",
    ),
)


DATA_GOV_DATASETS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="sitca_domestic_fund_monthly_report_index",
        kind="data_gov",
        source="data.gov.tw / SITCA",
        description="Domestic fund ISIN, report URL, and manager directory; current open-data snapshot, not historical holdings.",
        tags=("sitca", "fund", "directory", "monthly", "data_gov", "snapshot"),
        data_gov_id="21404",
    ),
    DatasetSpec(
        name="sitca_domestic_fund_basic",
        kind="data_gov",
        source="data.gov.tw / SITCA",
        description="Domestic fund identity, scale, and investment-area metadata; current open-data snapshot.",
        tags=("sitca", "fund", "directory", "monthly", "data_gov", "snapshot"),
        data_gov_id="43476",
    ),
    DatasetSpec(
        name="sitca_domestic_fund_nav",
        kind="data_gov",
        source="data.gov.tw / SITCA",
        description="Official domestic fund NAV by share class, currency, and valuation date.",
        tags=("sitca", "fund", "nav", "daily", "data_gov", "snapshot"),
        data_gov_id="11109",
    ),
    DatasetSpec(
        name="tdcc_offshore_fund_market_by_category",
        kind="data_gov",
        source="data.gov.tw / TDCC",
        description="Monthly subscriptions, redemptions, net flows and Taiwan investor holdings of offshore funds by category.",
        tags=("tdcc", "fund", "monthly", "data_gov", "snapshot"),
        data_gov_id="20625",
    ),
    DatasetSpec(
        name="twse_etf_fund_basic",
        kind="data_gov",
        source="data.gov.tw / TWSE",
        description="ETF identity, issuer, listing, and benchmark metadata; current open-data snapshot, not PCF or holdings.",
        tags=("twse", "etf", "fund", "directory", "monthly", "data_gov", "snapshot"),
        data_gov_id="157399",
    ),
    DatasetSpec(
        name="data_gov_tdcc_shareholding_distribution",
        kind="data_gov",
        source="data.gov.tw",
        description="TDCC shareholding distribution metadata-resolved CSV.",
        tags=("tdcc", "ownership", "data_gov", "snapshot"),
        data_gov_id="11452",
    ),
    DatasetSpec(
        name="cbc_usdtwd_closing_rate",
        kind="data_gov",
        source="data.gov.tw",
        description="CBC interbank USD/TWD closing rates.",
        tags=("cbc", "macro", "fx", "daily", "data_gov"),
        data_gov_id="7232",
    ),
    DatasetSpec(
        name="cbc_overnight_rate",
        kind="data_gov",
        source="data.gov.tw",
        description="CBC financial industry overnight call loan rate.",
        tags=("cbc", "macro", "rate", "daily", "data_gov"),
        data_gov_id="6023",
    ),
    DatasetSpec(
        name="cbc_money_aggregates",
        kind="data_gov",
        source="data.gov.tw",
        description="CBC money aggregates.",
        tags=("cbc", "macro", "money", "monthly", "data_gov"),
        data_gov_id="6024",
    ),
    DatasetSpec(
        name="cbc_fx_reserves",
        kind="data_gov",
        source="data.gov.tw",
        description="CBC foreign exchange reserves.",
        tags=("cbc", "macro", "reserves", "monthly", "data_gov"),
        data_gov_id="6025",
    ),
    DatasetSpec(
        name="dgbas_cpi_basic",
        kind="data_gov",
        source="data.gov.tw",
        description="DGBAS CPI basic classification index.",
        tags=("dgbas", "macro", "cpi", "monthly", "data_gov"),
        data_gov_id="6019",
    ),
    DatasetSpec(
        name="dgbas_unemployment_rate",
        kind="data_gov",
        source="data.gov.tw",
        description="DGBAS unemployment rate.",
        tags=("dgbas", "macro", "unemployment", "monthly", "data_gov"),
        data_gov_id="6637",
    ),
    DatasetSpec(
        name="dgbas_gdp_expenditure_sa",
        kind="data_gov",
        source="data.gov.tw",
        description="DGBAS seasonally adjusted GDP by expenditure.",
        tags=("dgbas", "macro", "gdp", "quarterly", "data_gov"),
        data_gov_id="6689",
    ),
    DatasetSpec(
        name="mof_customs_trade",
        kind="data_gov",
        source="data.gov.tw",
        description="MOF customs import/export trade statistics.",
        tags=("mof", "customs", "macro", "trade", "monthly", "data_gov"),
        data_gov_id="6053",
    ),
    DatasetSpec(
        name="mof_tax_revenue",
        kind="data_gov",
        source="data.gov.tw",
        description="MOF net tax revenue by tax item.",
        tags=("mof", "tax", "macro", "monthly", "data_gov"),
        data_gov_id="6671",
    ),
)


ADDITIONAL_OFFICIAL_CATALOGS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        name="gcis_open_data_catalog",
        kind="gcis_catalog",
        source="MOEA GCIS",
        description="All discoverable commercial-registration CSV resources, preserved by source resource and payload version.",
        tags=("gcis", "moea", "company", "business", "registration", "catalog"),
        url=GCIS_CATALOG_URL,
    ),
    DatasetSpec(
        name="fsc_open_data_catalog",
        kind="fsc_catalog",
        source="FSC public statistics API",
        description="All public FSC API datasets, preserved as official CSV exports by dataset and payload version.",
        tags=("fsc", "financial", "statistics", "catalog"),
        url=FSC_CATALOG_URL,
    ),
)


def _research_platform_sources() -> tuple[DatasetSpec, ...]:
    routes = Path(__file__).resolve().parents[1] / "configs/tw_research_openapi_routes.json"
    catalog = json.loads(routes.read_text(encoding="utf-8"))
    return tuple(
        DatasetSpec(name=_api_dataset_name(venue, path), kind="snapshot_url", source=f"{venue.upper()} OpenAPI",
                    description=title.strip(),
                    tags=("research_platform", "snapshot"), url=entry["api"] + path)
        for venue, entry in catalog["venues"].items() for path, title in entry["additional_snapshots"].items()
    )


RESEARCH_PLATFORM_DATASETS = (*_research_platform_sources(), DatasetSpec(
    name="twse_recurring_investment_rank", kind="monthly_rank", source="TWSE",
    description="股票與 ETF 定期定額交易戶數月排行",
    tags=("research_platform", "monthly", "etf"), start_date="2020-10-01",
    url="https://www.twse.com.tw/rwd/zh/brokerService/ETFRank",
))

OFFICIAL_RESEARCH_REPORTS = (
    DatasetSpec("twse_settlement_default_history", "settlement_default", "TWSE",
                "上市違約交割申報金額與達門檻個股", ("official_research_report",),
                url="https://www.twse.com.tw/rwd/zh/announcement/BFIGTU", start_date="2019-02-01"),
    DatasetSpec("tpex_settlement_default_history", "settlement_default", "TPEx",
                "上櫃與興櫃違約交割申報金額與達門檻個股", ("official_research_report",),
                url="https://www.tpex.org.tw/www/zh-tw/bulletin/breach", start_date="2019-01-31"),
    DatasetSpec("tpex_recurring_investment_rank", "tpex_monthly_rank", "TPEx",
                "上櫃股票與 ETF 定期定額交易戶數月排行", ("official_research_report", "etf"),
                url="https://www.tpex.org.tw/www/zh-tw/trading/regularReport", start_date="2022-11-01"),
    DatasetSpec("mops_twse_passive_etf_quarterly_holdings", "etf_quarterly_holdings", "MOPS / TWSE",
                "上市境內被動 ETF 季底持股權重", ("official_research_report", "etf"),
                url="https://mopsov.twse.com.tw/mops/web/ajax_t78sb04", start_date="2003-01-01",
                request_params=(("FUNTYPE", "02"), ("fund_no", "0"))),
    DatasetSpec("mops_tpex_passive_etf_quarterly_holdings", "etf_quarterly_holdings", "MOPS / TPEx",
                "上櫃境內被動 ETF 季底持股權重", ("official_research_report", "etf"),
                url="https://mopsov.twse.com.tw/mops/web/ajax_o_t78sb04", start_date="2003-01-01",
                request_params=(("off", "1"), ("EID", "0"))),
)

OFFICIAL_ETF_FILING_INDEXES = tuple(
    DatasetSpec(f"mops_{market}_{category}_etf_quarterly_filings", "etf_filing_index", f"MOPS / {market.upper()}",
                f"{venue}{label} ETF 季度實際投資明細原檔索引", ("official_etf_filing_index", "etf"),
                url=f"https://mopsov.twse.com.tw/mops/web/ajax_{prefix}{route}", start_date=first,
                table_mode=market, request_params=(("form_style", style),))
    for market, venue, prefix in (("twse", "上市", ""), ("tpex", "上櫃", "o_"))
    for category, label, route, first, style in (
        ("foreign", "國外成分證券", "t78sb32", "2003-01-01", "holdings"),
        ("leveraged", "槓桿與反向", "t78sb33", "2014-01-01", "assets"),
        ("futures", "期貨", "t78sb34", "2014-01-01", "assets"),
        ("balanced", "股債平衡", "t78sb38", "2025-01-01", "holdings"),
    )
) + (
    DatasetSpec("mops_twse_offshore_etf_quarterly_filings", "etf_filing_index", "MOPS / TWSE",
                "上市境外 ETF 季度實際投資明細原檔索引", ("official_etf_filing_index", "etf"),
                url="https://mopsov.twse.com.tw/mops/web/ajax_t78sb31", start_date="2009-01-01",
                table_mode="twse", request_params=(("form_style", "holdings"),)),
)

OFFICIAL_ETF_FILING_HOLDINGS = DatasetSpec(
    "mops_etf_quarterly_filing_holdings", "etf_filing_holdings", "MOPS / TWSE / TPEx",
    "上市櫃 ETF 季報 PDF 的實際投資明細", ("official_etf_filing_holdings", "etf"),
    url="https://mopsov.twse.com.tw", start_date="2003-01-01",
)

OFFICIAL_ETF_ISSUER_HOLDINGS = DatasetSpec(
    "yuanta_passive_etf_daily_holdings", "etf_issuer_holdings", "元大投信",
    "元大被動 ETF 逐日實際持股與投資部位", ("official_etf_issuer_holdings", "etf"),
    url="https://etfapi.yuantaetfs.com/ectranslation/api/bridge", start_date="2003-06-30",
)

# The quoted currency counters share the underlying fund's portfolio.
# https://www.twse.com.tw/zh/products/system/dual-etf/introduction.html
# https://www.twse.com.tw/rwd/staticFiles/product/publication/0005000055.pdf
_MOPS_ETF_COUNTERS = {
    ("A00037", "00636K"): "00636", ("A00037", "00657K"): "00657",
    ("A00037", "00668K"): "00668", ("A00014", "00774C"): "00774B",
}
_MOPS_ETF_ENDED_LINKS = {
    ("A00047", "00843B", "2026-09-30"): (
        "https://www.tsit.com.tw/ETF/Home/NewsDetail?no=ART2025111047", "2022-07-20"),
    ("A00005", "00667", "2020-09-30"): (
        "https://www.twse.com.tw/zh/ETFortune/announcement?company=A00005&date=20181120&fund=00667&seq=1&type=listing",
        "2018-12-19"),
}
_MOPS_ETF_INCEPTIONS = {
    ("A00005", "00708L"): ("2017-08-23", "https://www.yuantaetf.com/product/detail/00708L/Basic_information"),
    ("A00026", "00847B"): ("2019-07-23", "https://www.tpex.org.tw/storage/eb_data/10807/10800083591.html"),
}
_MOPS_ETF_ISSUER_REPLACEMENTS = {
    "/nas/o_t78fun/2021/A00010_04_06_00696B_202104.pdf": (
        "https://websys.fsit.com.tw/FubonETF/Trade/Assets.aspx?stkId=00696B&ddate=2021%2F12%2F31&lan=TW",
        date(2021, 12, 30), "fubon"),
    "/nas/o_t78fun/2025/A00049_04_06_00959B_202501.pdf": (
        "https://www.uobam.com.tw/api/WebSite/pcfexcel/00515073/20250402", date(2025, 4, 2), "uobam"),
    "/nas/o_t78fun/2026/A00049_04_06_00984B_202603.pdf": (
        "https://www.uobam.com.tw/api/WebSite/pcfexcel/00580854/20261002", date(2026, 10, 2), "uobam"),
    "/nas/o_t78fun/2026/A00041_04_06_00750B_202603.pdf": (
        "https://www.kgifund.com.tw/Fund/DownLoadRedemptionExcel?fundID=J003&queryDate=10%2F02%2F2026%2000%3A00%3A00",
        date(2026, 10, 2), "kgi"),
}
_MOPS_ETF_EXTENDED_TIMEOUT = {"/nas/t78fun/2017/A00005_05_06_00667_201701.pdf": 120}
_MOPS_ETF_SWAPPED_2019_Q4 = {
    "/nas/o_t78fun/2019/A00016_04_06_00755B_201904.pdf": (
        "00793B", "68a38ab956783f8dfb41a2b8737e24be01d7eca682a50214310e40d6c63c78d2"),
    "/nas/o_t78fun/2019/A00016_04_06_00793B_201904.pdf": (
        "00755B", "9aa170ece1a715fc3252044dbbe227bdf656757f19a8980b8fe417d9d6ef1d86"),
}


def archive_research_report(metadata_dir: Path, root: Path, completed_at: str) -> Path:
    stamp = datetime.fromisoformat(completed_at)
    if stamp.tzinfo is None:
        raise ValueError("research report completion time requires a timezone")
    local_day = stamp.astimezone(timezone(timedelta(hours=8))).date().isoformat()
    return _write_immutable_raw(
        (metadata_dir / "download_report.csv").read_bytes(),
        root / "state" / "research_platform_observations" / local_day,
        "research_platform", ".csv", stem=stamp.astimezone(timezone.utc).strftime("%H%M%S%fZ"),
    )


def research_batch_current(metadata_dir: Path, root: Path) -> bool:
    """A same-day retry can reuse the exact cohort already delivered by the owner."""
    try:
        summary = json.loads((metadata_dir / "download_summary.json").read_bytes())
        observed = datetime.fromisoformat(summary["generated_at_utc"])
        if (Path(summary["output_dir"]).resolve() != root.resolve() or observed.tzinfo is None
                or observed.astimezone(timezone(timedelta(hours=8))).date().isoformat() != _snapshot_as_of_date()
                or summary["failed_count"] != 0):
            return False
        specs = {spec.name: spec.url for spec in RESEARCH_PLATFORM_DATASETS}
        manifest = json.loads((metadata_dir / "dataset_manifest.json").read_bytes())
        if {r["name"]: r["url"] for r in manifest} != specs:
            return False
        with (metadata_dir / "download_report.csv").open(newline="", encoding="utf-8") as handle:
            report = list(csv.DictReader(handle))
        if len(report) != len(specs) or {r["dataset"] for r in report} != specs.keys():
            return False
        for row in report:
            raw = None
            if row.get("raw_path"):
                raw = Path(row["raw_path"])
                if not raw.is_file() or not raw.resolve().is_relative_to((root / "raw" / row["dataset"]).resolve()):
                    return False
            if row["status"] == "empty":
                if raw is None or json.loads(raw.read_bytes()) != []:
                    return False
            elif (row["status"] not in {"ok", "up_to_date"} or int(row["rows"]) <= 0
                  or _read_existing_row_count(root / (row["dataset"] + ".parquet")) != int(row["rows"])):
                return False
        return True
    except (OSError, TypeError, ValueError, KeyError, csv.Error):
        return False


DEFAULT_DATASETS: dict[str, DatasetSpec] = {
    spec.name: spec
    for spec in (
        *HISTORICAL_DAILY_DATASETS,
        *DELISTED_DATASETS,
        *MODEL_USEFUL_SNAPSHOT_DATASETS,
        *SNAPSHOT_OPEN_DATASETS,
        *DATA_GOV_DATASETS,
    )
}

# The opening/source-event readiness contract counts DEFAULT_DATASETS. Keep
# broad background catalogs separately selectable so a first 700+ source
# catch-up cannot delay the TWSE/TPEx close and pre-open paths.
EXTENDED_DATASETS: dict[str, DatasetSpec] = {
    **DEFAULT_DATASETS,
    **{spec.name: spec for spec in ADDITIONAL_OFFICIAL_CATALOGS},
    **{spec.name: spec for spec in RESEARCH_PLATFORM_DATASETS},
    **{spec.name: spec for spec in OFFICIAL_RESEARCH_REPORTS},
    **{spec.name: spec for spec in OFFICIAL_ETF_FILING_INDEXES},
    OFFICIAL_ETF_FILING_HOLDINGS.name: OFFICIAL_ETF_FILING_HOLDINGS,
    OFFICIAL_ETF_ISSUER_HOLDINGS.name: OFFICIAL_ETF_ISSUER_HOLDINGS,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Taiwan free public datasets from TWSE, TPEx, MOPS, TDCC, TAIFEX, CBC, DGBAS, MOF, MOEA GCIS, and FSC."
    )
    parser.add_argument(
        "--mode",
        choices=DOWNLOAD_MODES,
        default="daily",
        help=(
            "rebuild: refetch the requested range into an atomic replacement; "
            "repair: inspect local coverage and fetch only missing/suspicious dates; "
            "daily: refresh a short overlap and append new dates. "
            "Legacy aliases full and daily-update remain accepted."
        ),
    )
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=["all"],
        help="Dataset names or tags/sources, e.g. all twse tpex gcis fsc; all-extended includes the background catalogs.",
    )
    parser.add_argument(
        "--start-date", default="earliest", help="Historical start date or 'earliest'."
    )
    parser.add_argument(
        "--end-date", default="today", help="Historical end date, today, or now."
    )
    parser.add_argument(
        "--same-session-rule-date",
        default=None,
        help=(
            "Explicit current-session date for the two day-trade eligibility "
            "feeds. This allows the pre-open official rule tables to extend "
            "beyond the prior close-based session calendar."
        ),
    )
    parser.add_argument(
        "--allow-daily-publication-lag",
        action="store_true",
        help=(
            "In daily mode only, do not fail the close-price pipeline when the "
            "current session's non-OHLCV close-optional reports have not been "
            "published yet. Historical gaps and core OHLCV failures remain fatal."
        ),
    )
    parser.add_argument(
        "--require-daily-close-publication",
        action="store_true",
        help=(
            "In daily mode, stop after the independent historical-source phase "
            "unless the requested TAIEX session and both TWSE/TPEx OHLCV files "
            "contain the requested close. This prevents expensive dependent "
            "downloads and derived rebuilds before the exchange has published."
        ),
    )
    parser.add_argument(
        "--allow-failed-datasets",
        nargs="*",
        default=[],
        help=(
            "Dataset names whose refresh failure is recorded but does not fail "
            "the run. Use only for inputs excluded or zero-filled by the model."
        ),
    )
    parser.add_argument(
        "--output-dir", default="data_tw_public", help="Output directory."
    )
    parser.add_argument(
        "--write-run-metadata",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Write dataset_manifest.json, download_report.csv, and "
            "download_summary.json. Disable only for a targeted in-place "
            "refresh whose parent workflow owns the directory-level metadata."
        ),
    )
    parser.add_argument(
        "--run-metadata-dir",
        type=Path,
        default=None,
        help=(
            "Optional directory for dataset_manifest.json, download_report.csv, "
            "and download_summary.json. Data files still go to --output-dir. "
            "Use this for publication probes so their evidence cannot overwrite "
            "the canonical live-root run metadata."
        ),
    )
    parser.add_argument(
        "--workers", type=int, default=4, help="Concurrent historical dataset workers."
    )
    parser.add_argument(
        "--date-workers",
        type=int,
        default=4,
        help="Concurrent date requests inside each historical dataset.",
    )
    parser.add_argument("--timeout", type=int, default=30, help="HTTP timeout seconds.")
    parser.add_argument(
        "--retries", type=int, default=3, help="Transient HTTP retry count per request."
    )
    parser.add_argument(
        "--retry-backoff",
        type=float,
        default=1.0,
        help="Base seconds for exponential retry backoff.",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.15,
        help="Delay between historical date requests per dataset.",
    )
    parser.add_argument(
        "--request-interval",
        type=float,
        default=None,
        help="Global minimum seconds between public HTTP requests. Default uses TW public profile.",
    )
    parser.add_argument(
        "--flush-every-dates",
        type=int,
        default=250,
        help="Write historical parquet after this many fetched dates; 0 writes once at the end.",
    )
    parser.add_argument(
        "--max-dates",
        type=int,
        default=None,
        help="Optional smoke-test cap per historical dataset.",
    )
    parser.add_argument(
        "--max-background-seconds", type=int, default=None,
        help="Yield between ETF holdings waves after this many elapsed seconds.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Overwrite eligible merged parquet outputs; for GCIS/FSC, recheck existing resource bytes for silent corrections while preserving immutable prior versions.",
    )
    parser.add_argument(
        "--resume",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Reuse validated per-date JSONL journal, partial parquet, and raw receipts. "
            "Use --no-resume for a deliberately fresh historical rebuild."
        ),
    )
    parser.add_argument(
        "--daily-overlap-days",
        type=int,
        default=7,
        help="Calendar-day overlap refreshed by daily mode to capture official corrections.",
    )
    parser.add_argument(
        "--empty-recheck-days",
        type=int,
        default=30,
        help="Repair mode rechecks recently empty weekdays instead of trusting them as holidays.",
    )
    parser.add_argument(
        "--require-taiex-session-calendar",
        action="store_true",
        help=(
            "Require the receipt-verified, coverage-complete twse_taiex_ohlc archive "
            "as the expected-session calendar for historical TWSE/TPEx sources; "
            "TPEx feature histories remain downstream of audited TPEx OHLCV sessions. "
            "The canonical outer TW data-layer workflow enables this fail-closed mode."
        ),
    )
    parser.add_argument(
        "--skip-raw", action="store_true", help="Do not persist raw response bytes."
    )
    parser.add_argument('--retry-working-capacity', action='store_true',
                        help='Exit 75 when every blocking dataset deferred for working storage capacity.')
    parser.add_argument(
        "--progress",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Show tqdm progress bars, including per-date bars for historical backfills.",
    )
    parser.add_argument(
        "--include-weekends",
        action="store_true",
        help="Do not skip weekends for historical daily URLs.",
    )
    parser.add_argument(
        "--verify-ssl",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Verify HTTPS certificates; retries once without verification on certificate errors.",
    )
    return parser.parse_args()


def _now_utc() -> str:
    # Two response completions can straddle the 09:00 boundary or correct the
    # same payload within one second; a second-rounded receipt loses ordering.
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _snapshot_as_of_date() -> str:
    """Return the local Taiwan date that owns a current-only snapshot."""

    return datetime.now(timezone(timedelta(hours=8))).date().isoformat()


def _safe_name(value: str, default: str = "resource") -> str:
    text = SAFE_NAME_PATTERN.sub("_", value.strip()).strip("._")
    return text or default


def _strip_html(value: Any) -> str:
    text = "" if value is None else str(value)
    text = html.unescape(text)
    text = HTML_TAG_PATTERN.sub("", text)
    return " ".join(text.replace("\u3000", " ").split())


def _strip_html_with_tag_boundaries(value: Any) -> str:
    text = "" if value is None else str(value)
    text = html.unescape(text)
    text = HTML_TAG_PATTERN.sub(" ", text)
    return " ".join(text.replace("\u3000", " ").split())


def _make_unique(names: list[str]) -> list[str]:
    counts: dict[str, int] = {}
    output: list[str] = []
    for raw in names:
        name = _strip_html(raw) or "column"
        count = counts.get(name, 0)
        counts[name] = count + 1
        output.append(name if count == 0 else f"{name}_{count + 1}")
    return output


def _parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def _iter_dates(start: date, end: date, *, include_weekends: bool) -> list[date]:
    if start > end:
        return []
    days: list[date] = []
    cur = start
    while cur <= end:
        if include_weekends or cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _canonical_mode(value: str) -> str:
    return MODE_ALIASES.get(str(value), str(value))


def _coverage_state_path(output_dir: Path, spec: DatasetSpec) -> Path:
    return output_dir / "state" / f"{spec.name}.json"


def _historical_resume_cache_key(spec: DatasetSpec) -> str:
    payload = {
        "journal_schema_version": HISTORICAL_JOURNAL_SCHEMA_VERSION,
        "parser_contract_version": _historical_parser_contract_version(spec),
        "spec": asdict(spec),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


def _historical_parser_contract_version(spec: DatasetSpec) -> int:
    return HISTORICAL_PARSER_CONTRACT_VERSION_BY_DATASET.get(
        spec.name,
        HISTORICAL_PARSER_CONTRACT_VERSION,
    )


def _historical_journal_path(output_dir: Path, spec: DatasetSpec) -> Path:
    return output_dir / "state" / "journals" / f"{spec.name}.jsonl"


def _historical_partial_path(
    output_dir: Path,
    spec: DatasetSpec,
    cache_key: str,
) -> Path:
    return output_dir / "state" / "partials" / f"{spec.name}.{cache_key}.parquet"


@contextmanager
def _historical_dataset_lock(output_dir: Path, spec: DatasetSpec):
    """Prevent two processes from mutating one dataset stage concurrently."""

    lock_path = output_dir / "state" / "locks" / f"{spec.name}.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+", encoding="utf-8")
    try:
        if fcntl is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(
                    f"another process is already updating {spec.name} in {output_dir}"
                ) from exc
        yield
        from stockagent.data.working_parquet import migrate_existing_tables
        migration = migrate_existing_tables([output_dir/f'{spec.name}.parquet'],
            source_identity={'provider':'tw_public','dataset':spec.name,'contract':'local_working_migration_v1'},
            limit=1)
        if migration['issues']:
            print(f'[tw-public] local storage migration deferred dataset={spec.name}',file=sys.stderr,flush=True)
    finally:
        if fcntl is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


def _append_jsonl(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode("utf-8")
    with _JOURNAL_LOCK:
        descriptor = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o644)
        try:
            offset = 0
            while offset < len(encoded):
                written = os.write(descriptor, encoded[offset:])
                if written <= 0:
                    raise OSError(f"short append while writing JSONL journal: {path}")
                offset += written
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _append_historical_journal_record(
    cache: HistoricalResumeCache,
    spec: DatasetSpec,
    result: HistoricalDateResult,
    *,
    status: str,
    source: str,
) -> None:
    raw_path_value: str | None = None
    raw_size: int | None = None
    raw_sha256: str | None = None
    if result.raw_path:
        raw_path = Path(result.raw_path)
        if source_is_file(raw_path):
            try:
                output_dir = cache.journal_path.parents[2]
                raw_path_value = str(
                    raw_path.resolve().relative_to(output_dir.resolve())
                )
            except (OSError, ValueError):
                raw_path_value = str(raw_path)
            raw_bytes = raw_path.read_bytes()
            raw_size = len(raw_bytes)
            raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        else:
            raw_path_value = str(raw_path)
    _append_jsonl(
        cache.journal_path,
        {
            "schema_version": HISTORICAL_JOURNAL_SCHEMA_VERSION,
            "cache_key": cache.cache_key,
            "dataset": spec.name,
            "date": result.day.isoformat(),
            "recorded_at_utc": _now_utc(),
            "status": status,
            "source": source,
            "url": result.url,
            "rows": int(result.frame.height),
            "raw_path": raw_path_value,
            "raw_size": raw_size,
            "raw_sha256": raw_sha256,
            "http_status": result.http_status,
            "content_type": result.content_type,
            "content_length": result.content_length,
            "body_sha256": result.body_sha256,
            "body_snippet": result.body_snippet,
            "response_attempts": int(result.response_attempts),
            "source_unavailable_reason": result.source_unavailable_reason,
            "error": result.error,
        },
    )


def _iter_historical_journal_records(
    path: Path,
    spec: DatasetSpec,
):
    """Yield valid append-only records, tolerating only a torn final write."""

    if not path_exists(path):
        return
    try:
        raw_text = path.read_text(encoding="utf-8")
        lines = raw_text.splitlines()
        for index, line in enumerate(lines):
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except (json.JSONDecodeError, TypeError):
                if index == len(lines) - 1 and not raw_text.endswith("\n"):
                    # A killed process may leave one incomplete trailing record.
                    # Earlier append-only records remain valid and remain usable.
                    continue
                raise ValueError(
                    f"corrupt non-terminal JSONL journal record {index + 1}: {path}"
                )
            if not isinstance(payload, dict):
                continue
            if payload.get("dataset") != spec.name:
                continue
            try:
                schema_version = int(payload.get("schema_version", -1))
            except (TypeError, ValueError):
                continue
            if schema_version != HISTORICAL_JOURNAL_SCHEMA_VERSION:
                continue
            try:
                day = _parse_date(str(payload.get("date", ""))[:10])
            except ValueError:
                continue
            yield day, payload
    except OSError:
        return


def _load_historical_journal_latest(
    path: Path,
    spec: DatasetSpec,
    cache_key: str,
) -> dict[date, dict[str, Any]]:
    latest: dict[date, dict[str, Any]] = {}
    for day, payload in _iter_historical_journal_records(path, spec):
        if payload.get("cache_key") == cache_key:
            latest[day] = payload
    return latest


def _validated_historical_failed_receipts(
    output_dir: Path,
    spec: DatasetSpec,
    allowed_dates: set[date],
) -> list[tuple[date, dict[str, Any], Path]]:
    """Return journal- and content-verified failed receipts for reparsing."""

    expected_parent = (output_dir / "raw_failures" / spec.name).resolve()
    candidates: dict[date, tuple[dict[str, Any], Path]] = {}
    journal_path = _historical_journal_path(output_dir, spec)
    for day, payload in _iter_historical_journal_records(journal_path, spec):
        if day not in allowed_dates:
            continue
        if (
            payload.get("status") != "failed"
            or payload.get("source") != "network"
            or payload.get("source_unavailable_reason") is not None
            or not str(payload.get("error") or "").strip()
        ):
            continue
        try:
            if (
                int(payload.get("rows", -1)) != 0
                or int(payload.get("http_status", -1)) != 200
            ):
                continue
        except (TypeError, ValueError):
            continue

        expected_url, _response_kind = _historical_request_info(spec, day)
        allowed_urls = [expected_url]
        fallback_url = _historical_response_fallback_url(spec, expected_url)
        if fallback_url is not None:
            allowed_urls.append(fallback_url)
        allowed_urls.extend(
            host_url
            for candidate_url in tuple(allowed_urls)
            if (host_url := _twse_official_host_fallback_url(candidate_url)) is not None
        )
        actual_url = str(payload.get("url") or "")
        if not any(
            _historical_urls_match_receipt(actual_url, candidate_url)
            for candidate_url in allowed_urls
        ):
            continue

        raw_path_value = payload.get("raw_path")
        if not raw_path_value:
            continue
        raw_path = Path(str(raw_path_value))
        if not raw_path.is_absolute():
            raw_path = output_dir / raw_path
        try:
            raw_path = raw_path.resolve()
        except OSError:
            continue
        if raw_path.parent != expected_parent or not source_is_file(raw_path):
            continue
        filename_match = re.fullmatch(
            rf"{re.escape(day.isoformat())}\.([0-9a-f]{{16}})\.(html|json|bin)",
            raw_path.name,
        )
        if filename_match is None:
            continue
        try:
            content = raw_path.read_bytes()
            raw_size = int(payload.get("raw_size", -1))
            content_length = int(payload.get("content_length", -1))
        except (OSError, TypeError, ValueError):
            continue
        digest = hashlib.sha256(content).hexdigest()
        if (
            raw_size != len(content)
            or content_length != len(content)
            or payload.get("raw_sha256") != digest
            or payload.get("body_sha256") != digest
            or filename_match.group(1) != digest[:16]
        ):
            continue
        candidates[day] = (payload, raw_path)
    return [(day, *candidates[day]) for day in sorted(candidates)]


def _known_source_unavailable_reason(
    spec: DatasetSpec,
    day: date,
) -> str | None:
    for range_start, range_end, reason in TPEX_KNOWN_SOURCE_UNAVAILABLE_RANGES.get(
        spec.name,
        (),
    ):
        if range_start <= day <= range_end:
            return reason
    return None


def _known_source_unavailable_range_summaries(
    spec: DatasetSpec,
    start: date,
    end: date,
    *,
    confirmed_dates: set[date] | None = None,
    expected_dates: set[date] | None = None,
) -> list[dict[str, Any]]:
    summaries: list[dict[str, Any]] = []
    confirmed = confirmed_dates or set()
    expected = expected_dates or set()
    for range_start, range_end, reason in TPEX_KNOWN_SOURCE_UNAVAILABLE_RANGES.get(
        spec.name,
        (),
    ):
        selected_start = max(start, range_start)
        selected_end = min(end, range_end)
        if selected_start > selected_end:
            continue
        summaries.append(
            {
                "start": selected_start.isoformat(),
                "end": selected_end.isoformat(),
                "reason": reason,
                "confirmed_dates": sum(
                    selected_start <= day <= selected_end for day in confirmed
                ),
                "expected_session_dates": sum(
                    selected_start <= day <= selected_end for day in expected
                ),
            }
        )
    return summaries


def _historical_urls_match_receipt(actual_url: str, expected_url: str) -> bool:
    try:
        actual = urlparse(actual_url)
        expected = urlparse(expected_url)
        actual_query = sorted(
            (key, value)
            for key, value in parse_qsl(actual.query, keep_blank_values=True)
            if key != "_"
        )
        expected_query = sorted(
            (key, value)
            for key, value in parse_qsl(expected.query, keep_blank_values=True)
            if key != "_"
        )
    except (TypeError, ValueError):
        return False
    return (
        actual.scheme.lower(),
        actual.netloc.lower(),
        actual.path,
        actual_query,
    ) == (
        expected.scheme.lower(),
        expected.netloc.lower(),
        expected.path,
        expected_query,
    )


def _source_unavailable_content_is_explicit_no_data(
    spec: DatasetSpec,
    day: date,
    content: bytes,
) -> bool:
    if not content:
        return False
    try:
        decoded, _ = _decode_bytes(content)
        payload = json.loads(decoded)
        if not isinstance(payload, dict):
            return False
        _validate_json_historical_response_date(payload, spec, day)
        explicit_no_data = _json_payload_explicitly_reports_no_data(
            payload
        ) or _json_payload_has_structured_empty_table(payload, spec)
        if not explicit_no_data or _json_payload_status_error(payload) is not None:
            return False
        frame = _normalize_historical_frame(
            spec,
            _parse_json_table_payload(payload, spec, day),
        )
        return frame.is_empty()
    except Exception:
        return False


def _source_unavailable_receipt_path(
    output_dir: Path,
    spec: DatasetSpec,
    raw_path_value: Any,
) -> Path | None:
    if not raw_path_value:
        return None
    candidate = Path(str(raw_path_value))
    if not candidate.is_absolute():
        candidate = output_dir / candidate
    try:
        resolved = candidate.resolve()
        expected_parent = (output_dir / "raw_empty" / spec.name).resolve()
    except OSError:
        return None
    if resolved.parent != expected_parent or not source_is_file(resolved):
        return None
    return resolved


def _source_unavailable_receipt_payload_is_valid(
    output_dir: Path,
    spec: DatasetSpec,
    day: date,
    payload: dict[str, Any],
) -> bool:
    reason = _known_source_unavailable_reason(spec, day)
    if reason is None or payload.get("source_unavailable_reason") != reason:
        return False
    try:
        if int(payload.get("http_status", -1)) != 200:
            return False
    except (TypeError, ValueError):
        return False
    expected_url, response_kind = _historical_request_info(spec, day)
    if response_kind != "json" or not _historical_urls_match_receipt(
        str(payload.get("url", "")),
        expected_url,
    ):
        return False
    raw_path = _source_unavailable_receipt_path(
        output_dir,
        spec,
        payload.get("raw_path"),
    )
    if raw_path is None:
        return False
    try:
        content = raw_path.read_bytes()
        raw_size = int(payload.get("raw_size", -1))
        content_length = int(payload.get("content_length", -1))
    except (OSError, TypeError, ValueError):
        return False
    digest = hashlib.sha256(content).hexdigest()
    if (
        raw_size != len(content)
        or content_length != len(content)
        or payload.get("raw_sha256") != digest
        or payload.get("body_sha256") != digest
    ):
        return False
    return _source_unavailable_content_is_explicit_no_data(
        spec,
        day,
        content,
    )


def _validated_source_unavailable_receipt_dates(
    output_dir: Path,
    spec: DatasetSpec,
    allowed_dates: set[date],
) -> set[date]:
    if spec.name not in TPEX_KNOWN_SOURCE_UNAVAILABLE_RANGES:
        return set()
    latest = _load_historical_journal_latest(
        _historical_journal_path(output_dir, spec),
        spec,
        _historical_resume_cache_key(spec),
    )
    return {
        day
        for day, payload in latest.items()
        if day in allowed_dates
        and payload.get("status") == "empty"
        and _source_unavailable_receipt_payload_is_valid(
            output_dir,
            spec,
            day,
            payload,
        )
    }


def _source_unavailable_result_receipt_is_valid(
    output_dir: Path,
    spec: DatasetSpec,
    result: HistoricalDateResult,
) -> bool:
    raw_path = Path(result.raw_path) if result.raw_path else None
    if raw_path is None:
        return False
    # Download commands commonly receive a stage-relative ``--output-dir``.
    # In that case _write_immutable_raw() returns a cwd-relative path that
    # already contains the output directory. Treating it as relative to
    # output_dir a second time would produce ``stage/stage/raw_empty/...`` and
    # incorrectly journal a verified known-gap receipt as failed. Normalize
    # the existing path to absolute before the confined receipt validator.
    if not raw_path.is_absolute():
        if source_is_file(raw_path):
            raw_path = raw_path.resolve()
        else:
            candidate = output_dir / raw_path
            if source_is_file(candidate):
                raw_path = candidate.resolve()
    if not source_is_file(raw_path):
        return False
    try:
        content = raw_path.read_bytes()
    except OSError:
        return False
    digest = hashlib.sha256(content).hexdigest()
    return _source_unavailable_receipt_payload_is_valid(
        output_dir,
        spec,
        result.day,
        {
            "source_unavailable_reason": result.source_unavailable_reason,
            "http_status": result.http_status,
            "url": result.url,
            "raw_path": str(raw_path),
            "raw_size": len(content),
            "content_length": result.content_length,
            "raw_sha256": digest,
            "body_sha256": result.body_sha256,
        },
    )


def _load_coverage_state(path: Path, spec: DatasetSpec) -> dict[str, Any]:
    empty = {
        "schema_version": COVERAGE_STATE_SCHEMA_VERSION,
        "dataset": spec.name,
        "confirmed_empty_dates": [],
        "failed_dates": {},
        "coverage_complete": False,
    }
    if not path_exists(path):
        return empty
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return empty
    if not isinstance(payload, dict):
        return empty
    if payload.get("dataset") != spec.name:
        return empty
    if int(payload.get("schema_version", -1)) != COVERAGE_STATE_SCHEMA_VERSION:
        return empty
    return {**empty, **payload}


def _state_date_set(state: dict[str, Any], key: str) -> set[date]:
    values = state.get(key, [])
    if not isinstance(values, list):
        return set()
    parsed: set[date] = set()
    for value in values:
        try:
            parsed.add(_parse_date(str(value)[:10]))
        except ValueError:
            continue
    return parsed


def _state_failed_date_set(state: dict[str, Any]) -> set[date]:
    values = state.get("failed_dates", {})
    if not isinstance(values, dict):
        return set()
    parsed: set[date] = set()
    for value in values:
        try:
            parsed.add(_parse_date(str(value)[:10]))
        except ValueError:
            continue
    return parsed


def _existing_date_counts(path: Path) -> tuple[dict[date, int], list[str]]:
    if not source_exists(path):
        return {}, []
    schema = pq.read_schema(path).names
    if DATE_COLUMN not in schema:
        raise ValueError(f"existing parquet has no {DATE_COLUMN!r} column: {path}")
    counts = (
        collect_parquet(path, lambda scan: (scan
        .select(pl.col(DATE_COLUMN).cast(pl.Utf8, strict=False).alias(DATE_COLUMN))
        .group_by(DATE_COLUMN)
        .len()))
    )
    output: dict[date, int] = {}
    invalid: list[str] = []
    for raw_date, count in counts.iter_rows():
        try:
            parsed = _parse_date(str(raw_date)[:10])
        except (TypeError, ValueError):
            invalid.append(str(raw_date))
            continue
        output[parsed] = output.get(parsed, 0) + int(count)
    return output, invalid


def _malformed_twse_ohlcv_source_dates(path: Path) -> set[date]:
    """Recover only official request dates for malformed canonical date cells.

    A source URL schedules a re-fetch; it never by itself rewrites a row. The
    newly fetched official row must contain the same symbol before merge may
    retire the malformed copy.
    """
    if not source_exists(path):
        return set()
    schema = set(pq.read_schema(path).names)
    if not {DATE_COLUMN, "_url", "證券代號"} <= schema:
        raise ValueError("malformed TWSE OHLCV date cannot be traced to its source URL")
    invalid = (
        collect_parquet(path, lambda scan: (scan
        .select(DATE_COLUMN, "_url", "證券代號")
        .filter(pl.col(DATE_COLUMN).str.strptime(pl.Date, "%Y-%m-%d", strict=False).is_null())))
    )
    days: set[date] = set()
    for row in invalid.iter_rows(named=True):
        parsed = urlparse(str(row["_url"] or ""))
        query = dict(parse_qsl(parsed.query))
        token = query.get("date", "")
        if (parsed.scheme != "https" or parsed.netloc not in {"www.twse.com.tw", "wwwc.twse.com.tw"}
                or parsed.path != "/rwd/zh/afterTrading/MI_INDEX"
                or query.get("type") != "ALLBUT0999" or not re.fullmatch(r"\d{8}", token)
                or not str(row["證券代號"] or "").strip()):
            raise ValueError(f"malformed TWSE OHLCV date has unverified source: {row!r}")
        days.add(datetime.strptime(token, "%Y%m%d").date())
    return days


def _suspicious_ohlcv_dates(
    path: Path,
    spec: DatasetSpec,
    counts: dict[date, int],
) -> tuple[set[date], list[str]]:
    required = OHLCV_REQUIRED_COLUMNS.get(spec.name) or HISTORICAL_REQUIRED_COLUMNS.get(
        spec.name
    )
    if not required or not source_exists(path) or not counts:
        return set(), []
    schema = set(pq.read_schema(path).names)
    missing_columns = [column for column in required if column not in schema]
    if missing_columns:
        return set(counts), [f"missing_columns={','.join(missing_columns)}"]

    suspicious: set[date] = set()
    issues: list[str] = []
    symbol_column = HISTORICAL_SYMBOL_COLUMNS[spec.name]
    duplicate_dates = (
        collect_parquet(path, lambda scan: (scan
        .select(
            pl.col(DATE_COLUMN).cast(pl.Utf8, strict=False).alias(DATE_COLUMN),
            pl.col(symbol_column).cast(pl.Utf8, strict=False).alias("_symbol"),
        )
        .drop_nulls([DATE_COLUMN, "_symbol"])
        .group_by([DATE_COLUMN, "_symbol"])
        .len()
        .filter(pl.col("len") > 1)
        .select(DATE_COLUMN)
        .unique()))
    )
    for value in duplicate_dates.get_column(DATE_COLUMN).to_list():
        try:
            suspicious.add(_parse_date(str(value)[:10]))
        except ValueError:
            continue
    if suspicious:
        issues.append(f"duplicate_symbol_dates={len(suspicious)}")

    if spec.name not in OHLCV_REQUIRED_COLUMNS:
        return suspicious, issues

    def number(column: str) -> pl.Expr:
        return (
            pl.col(column)
            .cast(pl.Utf8, strict=False)
            .str.replace_all(",", "")
            .str.strip_chars()
            .cast(pl.Float64, strict=False)
        )

    volume_column, open_column, high_column, low_column, close_column = required[1:]
    has_tpex_average_evidence = spec.name == "tpex_daily_ohlcv" and {
        "均價",
        "成交金額(元)",
    }.issubset(schema)
    # Legacy TPEx daily reports use O=H=L=0 as an explicit unavailable K-line
    # sentinel for a small number of rows that still have an official positive
    # close and volume.  It is not a corrupt date: the raw archive remains
    # unchanged, while the downstream per-symbol builder records and converts
    # this exact sentinel to a flat bar at the same official close.
    legacy_tpex_zero_ohlc = (
        (
            pl.all_horizontal(
                pl.col("_open") == 0.0,
                pl.col("_high") == 0.0,
                pl.col("_low") == 0.0,
            )
            & pl.col("_close").is_not_null()
            & (pl.col("_close") > 0.0)
        )
        | (
            pl.all_horizontal(
                pl.col("_open") == 0.0,
                pl.col("_high") == 0.0,
                pl.col("_low") == 0.0,
                pl.col("_close") == 0.0,
            )
            & (pl.col("_volume") > 0.0)
            & (pl.col("_average") > 0.0)
            & (pl.col("_amount") > 0.0)
            & (
                ((pl.col("_amount") / pl.col("_volume")) - pl.col("_average")).abs()
                <= 0.011
            )
        )
        if spec.name == "tpex_daily_ohlcv"
        else pl.lit(False)
    ).fill_null(False)
    invalid_bar_dates = (
        collect_parquet(path, lambda scan: (scan
        .select(
            pl.col(DATE_COLUMN).cast(pl.Utf8, strict=False).alias(DATE_COLUMN),
            number(volume_column).alias("_volume"),
            number(open_column).alias("_open"),
            number(high_column).alias("_high"),
            number(low_column).alias("_low"),
            number(close_column).alias("_close"),
            (
                number("均價")
                if has_tpex_average_evidence
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_average"),
            (
                number("成交金額(元)")
                if has_tpex_average_evidence
                else pl.lit(None, dtype=pl.Float64)
            ).alias("_amount"),
        )
        .filter(
            (pl.col("_volume").is_not_null() & (pl.col("_volume") < 0.0))
            | (
                pl.all_horizontal(
                    pl.col("_open").is_not_null(),
                    pl.col("_high").is_not_null(),
                    pl.col("_low").is_not_null(),
                    pl.col("_close").is_not_null(),
                )
                & (pl.col("_volume").fill_null(0.0) > 0.0)
                & ~legacy_tpex_zero_ohlc
                & (
                    (pl.min_horizontal("_open", "_high", "_low", "_close") <= 0.0)
                    | (pl.col("_high") < pl.max_horizontal("_open", "_low", "_close"))
                    | (pl.col("_low") > pl.min_horizontal("_open", "_high", "_close"))
                )
            )
        )
        .select(DATE_COLUMN)
        .unique()))
    )
    invalid_dates: set[date] = set()
    for value in invalid_bar_dates.get_column(DATE_COLUMN).to_list():
        try:
            invalid_dates.add(_parse_date(str(value)[:10]))
        except ValueError:
            continue
    suspicious.update(invalid_dates)
    if invalid_dates:
        issues.append(f"invalid_ohlcv_dates={len(invalid_dates)}")

    ordered = sorted(counts)
    low_row_dates: set[date] = set()
    for idx in range(1, len(ordered) - 1):
        current = ordered[idx]
        neighbor_floor = min(counts[ordered[idx - 1]], counts[ordered[idx + 1]])
        if neighbor_floor >= 100 and counts[current] < max(
            10, int(neighbor_floor * 0.35)
        ):
            low_row_dates.add(current)
    suspicious.update(low_row_dates)
    if low_row_dates:
        issues.append(f"abnormally_low_row_dates={len(low_row_dates)}")
    return suspicious, issues


def _historical_bounds(
    spec: DatasetSpec, args: argparse.Namespace
) -> tuple[date, date]:
    configured_start = _parse_date(spec.start_date or "2000-01-01")
    start = (
        configured_start
        if args.start_date == "earliest"
        else max(configured_start, _parse_date(args.start_date))
    )
    end = _parse_date(resolve_end_date(args.end_date))
    return start, end


def _tpex_calendar_spec() -> DatasetSpec:
    return next(
        spec
        for spec in HISTORICAL_DAILY_DATASETS
        if spec.name == TPEX_OFFICIAL_CALENDAR_DATASET
    )


def _requires_strict_session_calendar(
    spec: DatasetSpec, args: argparse.Namespace
) -> bool:
    return spec.kind == "historical_json_table" and bool(
        getattr(args, "require_taiex_session_calendar", False)
    )


def _uses_taiex_session_calendar(spec: DatasetSpec, args: argparse.Namespace) -> bool:
    # TPEx feature histories deliberately remain downstream of the audited TPEx
    # OHLCV session set. Every other historical source uses the receipt-bound
    # official TAIEX actual-session archive directly in canonical strict mode.
    return (
        _requires_strict_session_calendar(spec, args)
        and spec.name not in TPEX_SESSION_DEPENDENT_DATASETS
    )


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _stable_file_identity(path: Path) -> tuple[int, int, int, int]:
    """Return mutation-relevant stat fields, deliberately excluding atime."""

    stat = path.stat()
    return (
        int(stat.st_dev),
        int(stat.st_ino),
        int(stat.st_size),
        int(stat.st_mtime_ns),
    )


def _validated_taiex_session_dates(
    output_dir: Path,
    start: date,
    end: date,
) -> tuple[set[date], str]:
    """Load a portable, receipt-verified TAIEX session calendar.

    The monthly TAIEX downloader certifies coverage by requested month.  This
    consumer additionally binds that certification to the exact canonical
    parquet bytes before using its dates to decide which historical weekdays may
    be skipped. A copied production tree remains valid because receipt paths are
    deliberately tree-relative/basename based rather than tied to a stage root.
    """

    parquet_path = output_dir / f"{TAIEX_SESSION_CALENDAR_DATASET}.parquet"
    summary_path = output_dir / f"{TAIEX_SESSION_CALENDAR_DATASET}.summary.json"
    if not source_is_file(parquet_path) or not source_is_file(summary_path):
        raise RuntimeError(
            "strict historical coverage requires twse_taiex_ohlc.parquet and "
            "twse_taiex_ohlc.summary.json; run the TAIEX monthly stage first"
        )

    from stockagent.data.parquet_lineage import ParquetLineage
    from stockagent.data.partitioned_parquet import is_partition_manifest
    # The published logical table may now point at a sealed working manifest
    # while its preserved legacy .parquet remains on disk. Validate and read
    # the selected generation, never the stale compatibility file.
    selected_path = resolve_source(parquet_path).resolve(strict=True)
    # Legacy byte files must reach the historical size/hash receipt check
    # before opening their Parquet footer; a damaged file remains a receipt
    # mismatch, not an early parser exception.
    lineage = ParquetLineage(parquet_path) if is_partition_manifest(selected_path) else None
    parquet_stat = selected_path.stat()
    summary_stat = summary_path.stat()
    parquet_identity = _stable_file_identity(selected_path)
    summary_identity = _stable_file_identity(summary_path)
    parquet_sha256 = _file_sha256(selected_path)
    summary_sha256 = _file_sha256(summary_path)
    if (
        _stable_file_identity(selected_path) != parquet_identity
        or _stable_file_identity(summary_path) != summary_identity
    ):
        raise RuntimeError("TAIEX session calendar files changed during validation")
    cache_key = (
        str(selected_path),
        int(parquet_stat.st_size),
        int(parquet_stat.st_mtime_ns),
        parquet_sha256,
        int(summary_stat.st_size),
        int(summary_stat.st_mtime_ns),
        summary_sha256,
    )
    with _TAIEX_SESSION_CACHE_LOCK:
        cached = _TAIEX_SESSION_CACHE.get(cache_key)

    if cached is None:
        try:
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, TypeError) as exc:
            raise RuntimeError(
                f"TAIEX session calendar summary is unreadable: {summary_path}"
            ) from exc
        if not isinstance(summary, dict):
            raise RuntimeError("TAIEX session calendar summary must be a JSON object")
        if (
            int(summary.get("schema_version", -1))
            != TAIEX_SESSION_CALENDAR_SUMMARY_SCHEMA_VERSION
        ):
            raise RuntimeError(
                "TAIEX session calendar summary schema_version is unsupported"
            )
        if summary.get("dataset") != TAIEX_SESSION_CALENDAR_DATASET:
            raise RuntimeError("TAIEX session calendar summary names the wrong dataset")
        if (
            summary.get("coverage_complete") is not True
            or summary.get("baseline_established") is not True
            or summary.get("replacement_promoted") is not True
            or int(summary.get("unresolved_month_count", -1)) != 0
            or int(summary.get("failed_count", -1)) != 0
        ):
            raise RuntimeError(
                "TAIEX session calendar requires a promoted, coverage-complete "
                "baseline with no unresolved or failed months"
            )
        try:
            coverage_start = _parse_date(
                str(summary.get("effective_start_date", ""))[:10]
            )
            coverage_end = _parse_date(str(summary.get("effective_end_date", ""))[:10])
        except ValueError as exc:
            raise RuntimeError(
                "TAIEX session calendar summary has invalid coverage bounds"
            ) from exc
        if coverage_start > coverage_end:
            raise RuntimeError(
                "TAIEX session calendar summary has reversed coverage bounds"
            )

        declared_canonical = Path(str(summary.get("canonical_path", "")))
        if declared_canonical.name != source_name(parquet_path):
            raise RuntimeError(
                "TAIEX session calendar canonical_path does not name the expected parquet"
            )
        receipt = summary.get("output_receipt")
        if not isinstance(receipt, dict):
            raise RuntimeError("TAIEX session calendar summary has no output receipt")
        receipt_path = Path(str(receipt.get("path", "")))
        if lineage is not None:
            if (receipt_path.is_absolute() or ".." in receipt_path.parts
                    or source_name(receipt_path) != source_name(parquet_path)
                    or (output_dir / receipt_path).resolve(strict=True) != selected_path):
                raise RuntimeError(
                    "TAIEX session calendar receipt does not name the selected generation"
                )
            if receipt.get("source_byte_lineage") != lineage.identity:
                raise RuntimeError(
                    "TAIEX session calendar partition lineage disagrees with its receipt"
                )
        elif receipt_path.name != source_name(parquet_path):
            raise RuntimeError(
                "TAIEX session calendar receipt does not name the expected parquet"
            )
        elif receipt.get("source_byte_lineage") is not None:
            lineage = ParquetLineage(parquet_path)
            if receipt["source_byte_lineage"] != lineage.identity:
                raise RuntimeError(
                    "TAIEX session calendar file lineage disagrees with its receipt"
                )
        try:
            receipt_size = int(receipt.get("size", -1))
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                "TAIEX session calendar receipt has an invalid size"
            ) from exc
        receipt_sha256 = str(receipt.get("sha256", "")).lower()
        if not re.fullmatch(r"[0-9a-f]{64}", receipt_sha256):
            raise RuntimeError("TAIEX session calendar receipt has an invalid sha256")
        if receipt_size != int(parquet_stat.st_size):
            raise RuntimeError(
                "TAIEX session calendar parquet size disagrees with its receipt"
            )
        if parquet_sha256 != receipt_sha256:
            raise RuntimeError(
                "TAIEX session calendar parquet sha256 disagrees with its receipt"
            )

        schema = set(lineage.source.schema.names if lineage is not None
                     else pq.read_schema(selected_path).names)
        missing_columns = [
            column
            for column in TAIEX_SESSION_CALENDAR_REQUIRED_COLUMNS
            if column not in schema
        ]
        if missing_columns:
            raise RuntimeError(
                "TAIEX session calendar parquet is missing required columns: "
                + ", ".join(missing_columns)
            )
        calendar = read_source_parquet(
            selected_path,
            columns=list(TAIEX_SESSION_CALENDAR_REQUIRED_COLUMNS),
        ).with_columns(pl.col("date").cast(pl.Date, strict=False))
        if calendar.is_empty():
            raise RuntimeError("TAIEX session calendar parquet has no rows")
        if calendar.get_column("date").null_count():
            raise RuntimeError("TAIEX session calendar parquet has invalid dates")
        if calendar.get_column("date").n_unique() != calendar.height:
            raise RuntimeError("TAIEX session calendar parquet has duplicate dates")
        numeric_columns = [
            pl.col(column).cast(pl.Float64, strict=False).alias(column)
            for column in (
                "opening_index",
                "highest_index",
                "lowest_index",
                "closing_index",
            )
        ]
        calendar = calendar.with_columns(numeric_columns)
        invalid = calendar.filter(
            pl.col("_dataset").is_null()
            | (pl.col("_dataset") != TAIEX_SESSION_CALENDAR_DATASET)
            | pl.col("_source").is_null()
            | (pl.col("_source") != "TWSE")
            | pl.col("_source_product").is_null()
            | (pl.col("_source_product") != "indicesReport/MI_5MINS_HIST")
            | pl.any_horizontal(
                *[
                    pl.col(column).is_null()
                    | ~pl.col(column).is_finite()
                    | (pl.col(column) <= 0.0)
                    for column in (
                        "opening_index",
                        "highest_index",
                        "lowest_index",
                        "closing_index",
                    )
                ]
            )
            | (
                pl.col("highest_index")
                < pl.max_horizontal("opening_index", "lowest_index", "closing_index")
            )
            | (
                pl.col("lowest_index")
                > pl.min_horizontal("opening_index", "highest_index", "closing_index")
            )
        )
        if not invalid.is_empty():
            raise RuntimeError(
                "TAIEX session calendar parquet has invalid data or provenance"
            )
        if int(summary.get("output_rows", -1)) != calendar.height:
            raise RuntimeError(
                "TAIEX session calendar row count disagrees with its summary"
            )
        cached = (
            coverage_start,
            coverage_end,
            frozenset(calendar.get_column("date").to_list()),
            receipt_sha256,
        )
        with _TAIEX_SESSION_CACHE_LOCK:
            _TAIEX_SESSION_CACHE.clear()
            _TAIEX_SESSION_CACHE[cache_key] = cached

    if lineage is not None:
        lineage.verify()
    coverage_start, coverage_end, sessions, receipt_sha256 = cached
    if coverage_start > start or coverage_end < end:
        raise RuntimeError(
            "TAIEX session calendar does not cover the complete requested range: "
            f"calendar={coverage_start.isoformat()}..{coverage_end.isoformat()} "
            f"requested={start.isoformat()}..{end.isoformat()}"
        )
    return {day for day in sessions if start <= day <= end}, receipt_sha256


def _validated_tpex_session_dates(
    output_dir: Path,
    start: date,
    end: date,
    *,
    expected_taiex_sessions: set[date] | None = None,
    expected_taiex_receipt: str | None = None,
) -> set[date]:
    """Return official TPEx sessions only after the OHLCV baseline passed audit."""

    spec = _tpex_calendar_spec()
    parquet_path = output_dir / f"{spec.name}.parquet"
    state_path = _coverage_state_path(output_dir, spec)
    if not source_exists(parquet_path) or not source_is_file(state_path):
        raise RuntimeError(
            "TPEx feature history requires a completed tpex_daily_ohlcv baseline; "
            "include tpex_daily_ohlcv in this run or rebuild it first"
        )
    parquet_stat = resolve_source(parquet_path).stat()
    state_stat = state_path.stat()
    cache_key = (
        str(parquet_path.resolve()),
        int(parquet_stat.st_size),
        int(parquet_stat.st_mtime_ns),
        int(state_stat.st_size),
        int(state_stat.st_mtime_ns),
    )
    with _TPEX_SESSION_CACHE_LOCK:
        cached = _TPEX_SESSION_CACHE.get(cache_key)
    if cached is None:
        state = _load_coverage_state(state_path, spec)
        if not bool(state.get("baseline_established")) or not bool(
            state.get("coverage_complete")
        ):
            raise RuntimeError(
                "TPEx feature history requires tpex_daily_ohlcv coverage_complete=true"
            )
        try:
            coverage_start = _parse_date(str(state.get("coverage_start", ""))[:10])
            checked_through = _parse_date(str(state.get("checked_through", ""))[:10])
        except ValueError as exc:
            raise RuntimeError(
                "tpex_daily_ohlcv coverage state has invalid calendar bounds"
            ) from exc
        counts, invalid_date_values = _existing_date_counts(parquet_path)
        if invalid_date_values:
            raise RuntimeError(
                "tpex_daily_ohlcv calendar contains invalid date values: "
                f"{len(invalid_date_values)}"
            )
        suspicious, issues = _suspicious_ohlcv_dates(parquet_path, spec, counts)
        if suspicious or issues:
            detail = "; ".join(issues) or f"suspicious_dates={len(suspicious)}"
            raise RuntimeError(
                "tpex_daily_ohlcv cannot be trusted as the TPEx calendar: " + detail
            )
        cached = (
            coverage_start,
            checked_through,
            frozenset(counts),
            (
                str(state.get("coverage_calendar_source"))
                if state.get("coverage_calendar_source") is not None
                else None
            ),
            (
                str(state.get("coverage_calendar_sha256"))
                if state.get("coverage_calendar_sha256") is not None
                else None
            ),
        )
        with _TPEX_SESSION_CACHE_LOCK:
            _TPEX_SESSION_CACHE.clear()
            _TPEX_SESSION_CACHE[cache_key] = cached

    (
        coverage_start,
        checked_through,
        sessions,
        calendar_source,
        calendar_sha256,
    ) = cached
    if coverage_start > start or checked_through < end:
        raise RuntimeError(
            "tpex_daily_ohlcv calendar does not cover requested TPEx feature range: "
            f"calendar={coverage_start.isoformat()}..{checked_through.isoformat()} "
            f"requested={start.isoformat()}..{end.isoformat()}"
        )
    selected = {day for day in sessions if start <= day <= end}
    if expected_taiex_sessions is not None:
        if calendar_source != TAIEX_SESSION_CALENDAR_DATASET:
            raise RuntimeError(
                "strict TPEx feature history requires a tpex_daily_ohlcv baseline "
                "built from the verified TAIEX session calendar"
            )
        if not expected_taiex_receipt or calendar_sha256 != expected_taiex_receipt:
            raise RuntimeError(
                "tpex_daily_ohlcv session-calendar receipt is stale or disagrees "
                "with the current TAIEX archive"
            )
        if selected != expected_taiex_sessions:
            missing = expected_taiex_sessions - selected
            unexpected = selected - expected_taiex_sessions
            raise RuntimeError(
                "audited TPEx OHLCV sessions disagree with the verified TAIEX "
                f"calendar: missing={len(missing)} unexpected={len(unexpected)}"
            )
    return selected


def _calendar_end_before_same_session(
    same_session_day: date, *, schedule_root: Path | None = None
) -> date:
    """Return the last verified open session before a same-session rule request.

    Weekends need no external evidence. A weekday closure must be proved by
    the canonical official calendar, including receipt-verified historical
    TAIEX closures. An absent or conflicting schedule cannot silently turn a
    missing report into a holiday.
    The no-root form preserves the weekday-only helper for callers that are
    not preparing a canonical same-session download.
    """

    candidate = same_session_day - timedelta(days=1)
    while candidate.weekday() >= 5:
        candidate -= timedelta(days=1)
    if schedule_root is None:
        return candidate
    # This downloader is also launched as a file path by systemd, where Python
    # puts downloader/ (not the repository root) on sys.path.
    repo_root = str(Path(__file__).resolve().parents[1])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from stockagent.live.market_status import (
        TW_HOLIDAY_SCHEDULE_NAME,
        tw_stock_day_decision,
    )

    if not source_is_file(schedule_root / TW_HOLIDAY_SCHEDULE_NAME):
        raise RuntimeError(
            "cannot prove the pre-session closure: canonical TWSE holiday "
            "schedule is missing from the requested output root"
        )

    while True:
        decision = tw_stock_day_decision(
            candidate, parquet_root=schedule_root
        )
        if decision.is_session:
            return candidate
        # The canonical owner also proves past closures with the fully
        # receipt-verified TAIEX calendar (including emergency closures).
        # Consume its structured decision, not one renderer's reason prefix.
        if decision.status != "closed":
            raise RuntimeError(
                "cannot prove the pre-session closure from official TWSE "
                f"schedule: {candidate.isoformat()}: {decision.reason}"
            )
        candidate -= timedelta(days=1)
        while candidate.weekday() >= 5:
            candidate -= timedelta(days=1)


_DAY_TRADE_RULE_DATASETS = frozenset({"twse_day_trade_eligibility", "tpex_day_trade_eligibility"})


def _closed_session_rule_announcements(
    spec: DatasetSpec, days: set[date], output_dir: Path,
) -> set[date]:
    """Retain official rule announcements for subsequently cancelled sessions.

    Rule publication is not a price observation or proof of trading. These
    dates remain outside expected/covered execution sessions; unknown dates
    and every price/report dataset retain the strict calendar rejection.
    """
    if spec.name not in _DAY_TRADE_RULE_DATASETS:
        return set()
    repo_root = str(Path(__file__).resolve().parents[1])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from stockagent.live.market_status import tw_stock_day_decision

    return {day for day in days
            if tw_stock_day_decision(day, parquet_root=output_dir).status == "closed"}


def _plan_historical_download(
    spec: DatasetSpec,
    args: argparse.Namespace,
    output_dir: Path,
) -> HistoricalDownloadPlan:
    mode = _canonical_mode(args.mode)
    start, end = _historical_bounds(spec, args)
    same_session_text = str(getattr(args, "same_session_rule_date", None) or "").strip()
    same_session_day: date | None = None
    if same_session_text and spec.name in _DAY_TRADE_RULE_DATASETS:
        same_session_day = _parse_date(same_session_text)
        if not start <= same_session_day <= end:
            raise ValueError(
                "--same-session-rule-date must be inside the requested range"
            )
    # An exact-date eligibility poll has no earlier sessions to validate.
    # Looking up a previous session here could block today's official rule
    # pair behind an unrelated prior-day calendar build. Wider rule requests
    # still prove every intervening closure; the exact-date source parser and
    # the independent live trading-calendar gate remain unchanged.
    close_bridge_cut = None
    if same_session_day is not None:
        close_bridge_cut = (same_session_day - timedelta(days=1)
                            if start == end == same_session_day else
                            _calendar_end_before_same_session(same_session_day, schedule_root=output_dir))
    taiex_calendar_receipt: str | None = None
    if spec.name in TPEX_SESSION_DEPENDENT_DATASETS:
        calendar_end = (
            min(end, close_bridge_cut)
            if close_bridge_cut is not None
            else end
        )
        expected_taiex_sessions: set[date] | None = None
        if _requires_strict_session_calendar(spec, args):
            if calendar_end >= start:
                expected_taiex_sessions, taiex_calendar_receipt = (
                    _validated_taiex_session_dates(
                        output_dir,
                        start,
                        calendar_end,
                    )
                )
            else:
                expected_taiex_sessions = set()
        all_weekdays = (
            _validated_tpex_session_dates(
                output_dir,
                start,
                calendar_end,
                expected_taiex_sessions=expected_taiex_sessions,
                expected_taiex_receipt=taiex_calendar_receipt,
            )
            if calendar_end >= start
            else set()
        )
        if same_session_day is not None:
            all_weekdays.add(same_session_day)
    elif _uses_taiex_session_calendar(spec, args):
        calendar_end = (
            min(end, close_bridge_cut)
            if close_bridge_cut is not None
            else end
        )
        if calendar_end >= start:
            all_weekdays, taiex_calendar_receipt = _validated_taiex_session_dates(
                output_dir,
                start,
                calendar_end,
            )
        else:
            all_weekdays = set()
        if same_session_day is not None:
            all_weekdays.add(same_session_day)
    else:
        all_weekdays = set(
            _iter_dates(
                start,
                end,
                include_weekends=bool(args.include_weekends),
            )
        )
        if close_bridge_cut is not None:
            # The verified schedule proved every intervening weekday closed.
            # Keep all older historical obligations and the exact target rule.
            all_weekdays = {
                day for day in all_weekdays
                if day <= close_bridge_cut or day >= same_session_day
            }
    parquet_path = output_dir / f"{spec.name}.parquet"
    state_path = _coverage_state_path(output_dir, spec)
    state = _load_coverage_state(state_path, spec)
    if close_bridge_cut is not None:
        state["same_session_rule_date"] = same_session_day.isoformat()
        state["same_session_official_closed_bridge"] = [
            day.isoformat()
            for day in _iter_dates(
                close_bridge_cut + timedelta(days=1),
                same_session_day - timedelta(days=1),
                include_weekends=False,
            )
        ]
    if _uses_taiex_session_calendar(spec, args):
        state["coverage_calendar_source"] = TAIEX_SESSION_CALENDAR_DATASET
        state["coverage_calendar_kind"] = "receipt_verified_official_open_sessions"
        state["coverage_calendar_sha256"] = taiex_calendar_receipt
        if same_session_day is not None:
            state["coverage_calendar_kind"] = (
                "receipt_verified_official_open_sessions_plus_same_session_rule"
            )
            state["same_session_rule_date"] = same_session_day.isoformat()
    elif spec.name in TPEX_SESSION_DEPENDENT_DATASETS:
        state["coverage_calendar_source"] = TPEX_OFFICIAL_CALENDAR_DATASET
        state["coverage_calendar_kind"] = (
            "validated_official_open_sessions_plus_same_session_rule"
            if same_session_day is not None
            else "validated_official_open_sessions"
        )
        if same_session_day is not None:
            state["same_session_rule_date"] = same_session_day.isoformat()
        if taiex_calendar_receipt is not None:
            state["root_coverage_calendar_source"] = TAIEX_SESSION_CALENDAR_DATASET
            state["root_coverage_calendar_sha256"] = taiex_calendar_receipt
    replace_output = mode == "rebuild" or bool(args.refresh)

    try:
        counts, invalid_date_values = _existing_date_counts(parquet_path)
    except Exception as exc:
        if mode == "daily":
            raise RuntimeError(
                f"daily mode requires a readable baseline for {spec.name}; run --mode repair: {exc}"
            ) from exc
        counts, invalid_date_values = {}, [f"unreadable:{type(exc).__name__}:{exc}"]
        replace_output = True
    if _requires_strict_session_calendar(spec, args):
        existing_in_range = {day for day in counts if start <= day <= end}
        calendar_disagreement = existing_in_range - all_weekdays
        retained_announcements = _closed_session_rule_announcements(
            spec, calendar_disagreement, output_dir,
        )
        if spec.name in _DAY_TRADE_RULE_DATASETS:
            state["retained_non_session_rule_contract"] = (
                "official_rule_announcement_on_verified_closed_session_v1"
            )
            state["retained_non_session_rule_dates"] = [
                day.isoformat() for day in sorted(retained_announcements)
            ]
            state["retained_non_session_rule_scope"] = {
                "start": start.isoformat(), "end": end.isoformat(),
            }
            # Do not add them to all_weekdays or let them discharge an actual
            # session's coverage obligation. The raw baseline is not deleted.
            calendar_disagreement -= retained_announcements
        if calendar_disagreement:
            examples = ", ".join(
                day.isoformat() for day in sorted(calendar_disagreement)[:5]
            )
            raise RuntimeError(
                f"{spec.name} canonical dates disagree with its verified "
                f"session calendar: count={len(calendar_disagreement)} "
                f"examples={examples}"
            )
    existing_dates = set(counts) & all_weekdays
    confirmed_empty = _state_date_set(state, "confirmed_empty_dates") & all_weekdays
    if _requires_strict_session_calendar(spec, args):
        # A validated session is expected to contain the requested official
        # report. The only reusable empties are individually receipt-verified
        # dates inside a declared official endpoint archive gap. Empty outcomes
        # from older weekday-based runs are never trusted as holidays.
        confirmed_empty = _validated_source_unavailable_receipt_dates(
            output_dir,
            spec,
            all_weekdays,
        )
    unresolved_failed = _state_failed_date_set(state) & all_weekdays
    try:
        suspicious_dates, suspicious_issues = _suspicious_ohlcv_dates(
            parquet_path, spec, counts
        )
    except Exception as exc:
        if mode == "daily":
            raise RuntimeError(
                f"daily mode could not validate {spec.name}; run --mode repair: {exc}"
            ) from exc
        suspicious_dates = set(counts)
        suspicious_issues = [f"validation_error={type(exc).__name__}:{exc}"]
    suspicious_dates &= all_weekdays
    if invalid_date_values:
        suspicious_issues.append(f"invalid_date_values={len(invalid_date_values)}")
        if not replace_output and spec.name != "twse_daily_ohlcv":
            raise RuntimeError(
                f"{spec.name} has untraceable invalid date values; rebuild from official source"
            )
        elif not replace_output and mode == "daily":
            raise RuntimeError(
                "TWSE daily OHLCV has malformed source dates; run --mode repair first"
            )
        elif not replace_output:
            traced_dates = _malformed_twse_ohlcv_source_dates(parquet_path)
            if not traced_dates or not traced_dates <= all_weekdays:
                raise RuntimeError("malformed TWSE OHLCV source dates fall outside verified sessions")
            suspicious_dates |= traced_dates

    if replace_output:
        requested = sorted(all_weekdays)
        missing_before = set(all_weekdays)
        confirmed_empty = set()
    elif mode == "repair":
        recheck_days = max(0, int(args.empty_recheck_days))
        recent_cutoff = end - timedelta(days=max(0, recheck_days - 1))
        trusted_empty = (
            set(confirmed_empty)
            if recheck_days == 0
            else {day for day in confirmed_empty if day < recent_cutoff}
        )
        missing_before = (
            all_weekdays - existing_dates - trusted_empty
        ) | unresolved_failed
        requested = sorted(missing_before | suspicious_dates)
    elif mode == "daily":
        if not source_exists(parquet_path) or not bool(state.get("baseline_established")):
            raise RuntimeError(
                f"daily mode requires a complete baseline for {spec.name}; run --mode rebuild or --mode repair first"
            )
        try:
            checked_through = _parse_date(str(state.get("checked_through", ""))[:10])
        except ValueError as exc:
            raise RuntimeError(
                f"daily mode found invalid coverage state for {spec.name}; run --mode repair"
            ) from exc
        overlap_days = max(1, int(args.daily_overlap_days))
        overlap_start = max(start, end - timedelta(days=overlap_days - 1))
        gap_start = max(start, checked_through + timedelta(days=1))
        requested_start = min(overlap_start, gap_start)
        requested = sorted(
            {day for day in all_weekdays if day >= requested_start} | unresolved_failed
        )
        missing_before = set(requested) - existing_dates - confirmed_empty
    else:
        raise ValueError(f"unsupported download mode: {mode}")

    state["last_plan_issues"] = suspicious_issues
    return HistoricalDownloadPlan(
        start=start,
        end=end,
        dates=requested,
        all_weekdays=all_weekdays,
        existing_dates=existing_dates,
        confirmed_empty_dates=confirmed_empty,
        suspicious_dates=suspicious_dates,
        missing_before=missing_before,
        replace_output=replace_output,
        state=state,
    )


def _roc_date_to_iso(value: str) -> str | None:
    text = value.strip()
    if not ROC_DATE_PATTERN.match(text):
        return None
    parts = [int(part) for part in text.split("/")]
    return date(parts[0] + 1911, parts[1], parts[2]).isoformat()


def _format_date(value: date, fmt: str) -> str:
    return value.strftime(fmt)


def _json_payload_status_error(payload: Any) -> str | None:
    if not isinstance(payload, dict):
        return None
    raw_status = payload.get("stat", payload.get("status", ""))
    status = _strip_html(raw_status).strip()
    if not status or status.lower() == "ok":
        return None
    lowered = status.lower()
    if any(marker in lowered for marker in NO_DATA_STATUS_MARKERS):
        return None
    return status


def _text_explicitly_reports_no_data(value: Any) -> bool:
    lowered = _strip_html(value).strip().lower()
    return bool(lowered) and any(marker in lowered for marker in NO_DATA_STATUS_MARKERS)


def _json_payload_explicitly_reports_no_data(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return False
    raw_status = payload.get("stat", payload.get("status", ""))
    return _text_explicitly_reports_no_data(raw_status)


def _declared_dates_from_text(value: Any) -> set[date]:
    text = _strip_html(value)
    declared: set[date] = set()
    compact = text.strip()
    if re.fullmatch(r"\d{8}", compact):
        try:
            declared.add(datetime.strptime(compact, "%Y%m%d").date())
        except ValueError:
            pass
    separated = re.fullmatch(
        r"(\d{2,4})\s*[/.-]\s*(\d{1,2})\s*[/.-]\s*(\d{1,2})",
        compact,
    )
    if separated:
        try:
            year = int(separated.group(1))
            if year < 1911:
                year += 1911
            declared.add(date(year, int(separated.group(2)), int(separated.group(3))))
        except ValueError:
            pass
    for raw_year, raw_month, raw_day in re.findall(
        r"(?<!\d)(\d{2,4})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日",
        text,
    ):
        try:
            year = int(raw_year)
            if year < 1911:
                year += 1911
            declared.add(date(year, int(raw_month), int(raw_day)))
        except ValueError:
            continue
    return declared


def _json_payload_declared_dates(payload: Any) -> set[date]:
    if not isinstance(payload, dict):
        return set()
    declared = _declared_dates_from_text(payload.get("date", ""))
    declared.update(_declared_dates_from_text(payload.get("title", "")))
    for table in payload.get("tables") or []:
        if isinstance(table, dict):
            declared.update(_declared_dates_from_text(table.get("title", "")))
    return declared


def _validate_json_historical_response_date(
    payload: Any,
    spec: DatasetSpec,
    requested_day: date,
) -> None:
    relevant_table_dates: set[date] = set()
    if isinstance(payload, dict):
        for table in payload.get("tables") or []:
            if not isinstance(table, dict):
                continue
            title = _strip_html(table.get("title", payload.get("title", "")))
            if _table_matches(spec.table_mode, title):
                relevant_table_dates.update(_declared_dates_from_text(title))
                if spec.name == "tpex_day_trade_eligibility":
                    relevant_table_dates.update(
                        _declared_dates_from_text(table.get("date", ""))
                    )

    strict_selected_table_and_payload_binding = spec.name in {
        "twse_daily_ohlcv",
        "twse_market_index",
        "twse_day_trade_eligibility",
        "tpex_day_trade_eligibility",
    }
    if spec.name in TWSE_ODDLOT_REPORTS:
        _, title, _ = TWSE_ODDLOT_REPORTS[spec.name]
        if (not isinstance(payload, dict) or str(payload.get("stat")).upper() != "OK"
                or title not in _strip_html(payload.get("title", ""))
                or not isinstance(fields := payload.get("fields"), list)
                or not all(isinstance(field, str) and field for field in fields) or len(fields) != len(set(fields))
                or not isinstance(rows := payload.get("data"), list) or not rows
                or any(not isinstance(row, list) or len(row) != len(fields) for row in rows)
                or ("total" in payload and payload["total"] != len(rows))):
            raise HistoricalResponseError(f"invalid official odd-lot report shape: {spec.name}")
        if (_declared_dates_from_text(payload.get("title", "")) != {requested_day}
                or _declared_dates_from_text(payload.get("date", "")) != {requested_day}):
            raise HistoricalResponseError(f"official odd-lot report date mismatch: {spec.name}")
        required = HISTORICAL_REQUIRED_COLUMNS[spec.name]
        if not set(required) <= set(fields):
            raise HistoricalResponseError(f"official odd-lot report is missing trade totals: {spec.name}")
        footer = dict(zip(fields, rows[-1], strict=True))
        if str(footer["證券代號"]).strip() or footer["證券名稱"] != "合計":
            raise HistoricalResponseError(f"official odd-lot report is missing its exact totals row: {spec.name}")
        amounts = [twse_report_trade_totals(dict(zip(fields, row, strict=True))) for row in rows[:-1]]
        if (not amounts or any(item is None for item in amounts)
                or twse_report_trade_totals(footer) != tuple(map(sum, zip(*amounts, strict=True)))):
            raise HistoricalResponseError(f"official odd-lot report totals do not reconcile: {spec.name}")
        return
    if strict_selected_table_and_payload_binding:
        if not relevant_table_dates:
            raise HistoricalResponseError(
                f"official response selected table declares no date for {spec.name}"
            )
        _validate_historical_response_date(
            spec,
            requested_day,
            relevant_table_dates,
        )

        # Official endpoints have returned bodies whose selected-table title
        # and top-level payload belonged to different sessions.  Treat both as
        # independent mandatory identity checks, never as hints to overwrite.
        top_level_dates = (
            _declared_dates_from_text(payload.get("date", ""))
            if isinstance(payload, dict)
            else set()
        )
        if not top_level_dates:
            raise HistoricalResponseError(
                f"official response top-level payload.date is missing for {spec.name}"
            )
        _validate_historical_response_date(
            spec,
            requested_day,
            top_level_dates,
        )

        raw_params = payload.get("params") if isinstance(payload, dict) else None
        if isinstance(raw_params, dict) and "date" in raw_params:
            parameter_dates = _declared_dates_from_text(raw_params.get("date", ""))
            if not parameter_dates:
                raise HistoricalResponseError(
                    f"official response params.date is invalid for {spec.name}"
                )
            _validate_historical_response_date(
                spec,
                requested_day,
                parameter_dates,
            )
        return

    if relevant_table_dates:
        # For other historical products, the selected table is the declaration
        # actually parsed into the dataset. Keep their contracts scoped until
        # equivalent independent evidence supports a stricter identity rule.
        _validate_historical_response_date(
            spec,
            requested_day,
            relevant_table_dates,
        )
        return

    _validate_historical_response_date(
        spec,
        requested_day,
        _json_payload_declared_dates(payload),
    )


def _json_payload_has_structured_empty_table(
    payload: Any,
    spec: DatasetSpec,
) -> bool:
    if not isinstance(payload, dict):
        return False
    candidates: list[dict[str, Any]] = [payload]
    candidates.extend(
        table for table in (payload.get("tables") or []) if isinstance(table, dict)
    )
    for table in candidates:
        fields = table.get("fields")
        data = table.get("data")
        title = _strip_html(table.get("title", payload.get("title", "")))
        if not isinstance(fields, list) or not fields:
            continue
        if not isinstance(data, list) or data:
            continue
        if _table_matches(spec.table_mode, title):
            return True
    return False


def _validate_historical_response_date(
    spec: DatasetSpec,
    requested_day: date,
    declared_dates: set[date],
) -> None:
    mismatched = sorted(day for day in declared_dates if day != requested_day)
    if mismatched:
        raise HistoricalResponseError(
            f"official response date mismatch for {spec.name}: "
            f"requested={requested_day.isoformat()} "
            f"declared={','.join(day.isoformat() for day in sorted(declared_dates))}"
        )


def _global_tw_public_rate_limiter() -> SharedRateLimiter:
    global _RATE_LIMITER
    if _RATE_LIMITER is None:
        with _RATE_LIMITER_LOCK:
            if _RATE_LIMITER is None:
                interval = resolve_request_interval("tw_public", None)
                _RATE_LIMITER = SharedRateLimiter(interval, name="tw_public")
    return _RATE_LIMITER


def _configure_tw_public_rate_limiter(requested_interval: float | None) -> float:
    global _RATE_LIMITER, _YUANTA_ETF_LIMITER
    interval = resolve_request_interval("tw_public", requested_interval)
    with _RATE_LIMITER_LOCK:
        _RATE_LIMITER = SharedRateLimiter(interval, name="tw_public")
        _YUANTA_ETF_LIMITER = None
    return interval


def _tw_public_request_limiter(url: str) -> SharedRateLimiter:
    default = _global_tw_public_rate_limiter()
    if urlparse(url).hostname != _YUANTA_ETF_HOST:
        return default
    global _YUANTA_ETF_LIMITER
    if _YUANTA_ETF_LIMITER is None:
        with _RATE_LIMITER_LOCK:
            if _YUANTA_ETF_LIMITER is None:
                _YUANTA_ETF_LIMITER = SharedRateLimiter(default.interval_seconds, name=_YUANTA_ETF_HOST)
    return _YUANTA_ETF_LIMITER


def _mops_handshake_alert(url: str, error: BaseException) -> bool:
    return (urlparse(url).hostname == "mopsov.twse.com.tw"
            and "SSLV3_ALERT_HANDSHAKE_FAILURE" in str(error))


def _mops_system_tls_response(url: str, method: str, *, headers: dict, timeout: float,
                              params=None, form=None, verify=True, wall_timeout=None) -> requests.Response:
    """Use the OS TLS client for the same public request, preserving certificate checks."""
    from email.parser import BytesParser

    if not url.startswith("https://mopsov.twse.com.tw/") or method not in {"HEAD", "POST", "GET"}:
        raise ValueError("unexpected MOPS transport target or method")
    request = requests.Request(method, url, params=params, data=form).prepare()
    total = wall_timeout or timeout
    with tempfile.TemporaryFile() as response_headers:
        cmd = ["curl", "--disable", "--silent", "--show-error", "--proto", "=https", "--connect-timeout", str(timeout),
               "--max-time", str(total), "--dump-header", f"/proc/self/fd/{response_headers.fileno()}"]
        if isinstance(verify, (str, Path)):
            cmd.extend(("--cacert", str(verify)))
        for key, value in headers.items():
            cmd.extend(("--header", f"{key}: {value}"))
        if method == "HEAD":
            cmd.append("--head")
        elif method == "POST":
            cmd.extend(("--data-binary", "@-"))
        try:
            result = subprocess.run([*cmd, "--url", request.url], input=(request.body or "").encode(),
                                    capture_output=True, pass_fds=(response_headers.fileno(),), timeout=total + 2)
        except (OSError, subprocess.SubprocessError) as error:
            raise requests.ConnectionError("official system TLS transport unavailable") from error
        if result.returncode:
            raise requests.ConnectionError(f"official system TLS transport exit {result.returncode}")
        response_headers.seek(0)
        blocks = [b for b in response_headers.read().replace(b"\r\n", b"\n").split(b"\n\n") if b.startswith(b"HTTP/")]
    status, _, fields = blocks[-1].partition(b"\n") if blocks else (b"", b"", b"")
    parts = status.split(maxsplit=2)
    if len(parts) < 2 or not parts[1].isdigit():
        raise requests.ConnectionError("missing official HTTP response status")
    response = requests.Response()
    response.status_code, response.url, response.request = int(parts[1]), request.url, request
    response.headers.update(dict(BytesParser().parsebytes(fields+b"\n\n", headersonly=True).items()))
    response._content, response._content_consumed = (b"" if method == "HEAD" else result.stdout), True
    response.encoding = requests.utils.get_encoding_from_headers(response.headers)
    return response


def _http_get(
    url: str,
    *,
    timeout: int,
    verify_ssl: bool | str,
    params: dict[str, str] | None = None,
    form: dict[str, str] | None = None,
    conditional_etag: str | None = None,
    conditional_modified_since: str | None = None,
    retries: int = 3,
    retry_backoff: float = 1.0,
    retry_security_blocks: bool = True,
    cancel_event: threading.Event | None = None,
    response_body_timeout: float | None = None,
    expected_response_bytes: int | None = None,
) -> requests.Response:
    strict_customs_tls = customs_publisher_requires_verified_tls(url)
    if strict_customs_tls and (urlparse(url).scheme != "https" or verify_ssl is False):
        raise ValueError("dataset 6053 requires verified HTTPS")
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json,text/csv,text/plain,text/javascript,application/xml,text/xml,*/*;q=0.8",
        "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
        "Referer": "https://www.yuantaetfs.com/" if urlparse(url).hostname == _YUANTA_ETF_HOST else "https://wwwc.twse.com.tw/",
        "X-Requested-With": "XMLHttpRequest",
    }
    if conditional_etag:
        headers["If-None-Match"] = conditional_etag
    elif conditional_modified_since:
        headers["If-Modified-Since"] = conditional_modified_since
    retry_count = max(0, int(retries))
    # TWSE's edge can return a location-less 307 when its rate guard trips.
    # It is a retryable throttle response, not a successful redirect.
    transient_statuses = {307, 403, 408, 429, 500, 502, 503, 504}
    last_error: requests.exceptions.RequestException | None = None
    network_attempts = 0

    def annotate_attempts(response: requests.Response) -> requests.Response:
        try:
            setattr(response, "_stockagent_response_attempts", network_attempts)
        except Exception:
            pass
        return response

    def close_response(response: requests.Response) -> None:
        close = getattr(response, "close", None)
        if callable(close):
            close()

    def request_once(session: requests.Session, *, verify: bool | str) -> requests.Response:
        started = time.monotonic()
        wall_timeout = timeout if response_body_timeout is None else response_body_timeout
        send = session.get if form is None else session.post
        response = send(
            url,
            params=params,
            headers=headers,
            timeout=(timeout, timeout),
            verify=verify,
            stream=True,
            **({"data": form} if form is not None else {}),
        )
        iter_content = getattr(response, "iter_content", None)
        if not callable(iter_content):
            return response
        try:
            chunks: list[bytes] = []
            received = 0
            for chunk in iter_content(chunk_size=1024 * 1024):
                if chunk:
                    chunks.append(chunk)
                    received += len(chunk)
                if expected_response_bytes is not None and received > expected_response_bytes:
                    raise ValueError("official response exceeds the advertised document size")
                if expected_response_bytes is None and time.monotonic() - started > wall_timeout:
                    raise requests.exceptions.Timeout(
                        f"response exceeded {wall_timeout}s wall timeout: "
                        f"{getattr(response, 'url', url)}"
                    )
            response._content = b"".join(chunks)
            response._content_consumed = True
            return response
        except BaseException:
            close_response(response)
            raise

    limiter = _tw_public_request_limiter(url)
    wait_options = {"cancel_event": cancel_event} if cancel_event is not None else {}
    for attempt in range(retry_count + 1):
        try:
            limiter.wait(**wait_options)
            session = _http_session()
            try:
                network_attempts += 1
                response = request_once(session, verify=verify_ssl)
            except requests.exceptions.SSLError as error:
                if _mops_handshake_alert(url, error):
                    limiter.wait(**wait_options)
                    network_attempts += 1
                    response = _mops_system_tls_response(url, "GET" if form is None else "POST", params=params,
                        form=form, headers=headers, timeout=timeout, wall_timeout=response_body_timeout, verify=verify_ssl)
                elif strict_customs_tls or verify_ssl is not True or urlparse(url).hostname == "mopsov.twse.com.tw":
                    raise
                else:
                    requests.packages.urllib3.disable_warnings(category=InsecureRequestWarning)
                    limiter.wait(**wait_options)
                    network_attempts += 1
                    response = request_once(session, verify=False)
            if (form is not None and urlparse(url).hostname == "mopsov.twse.com.tw"
                    and b"Too many query requests" in response.content[:4096]):
                # MOPS reports throttling in a successful HTML response.
                limiter.defer(max(30.0, _retry_delay_seconds(response, attempt, retry_backoff)))
                close_response(response)
                if attempt >= retry_count:
                    raise HistoricalResponseError("MOPS throttled the shared request window")
                continue
            security_block = _response_is_tw_public_security_block(response)
            if security_block:
                if not retry_security_blocks:
                    if cancel_event is not None:
                        response.raise_for_status()
                    return annotate_attempts(response)
                delay = _retry_delay_seconds(response, attempt, retry_backoff)
                limiter.defer(delay)
                time.sleep(delay)
                if attempt >= retry_count:
                    return annotate_attempts(response)
                close_response(response)
                continue
            if response.status_code in transient_statuses and attempt < retry_count:
                delay = _retry_delay_seconds(response, attempt, retry_backoff)
                limiter.defer(delay)
                time.sleep(delay)
                close_response(response)
                continue
            response.raise_for_status()
            return annotate_attempts(response)
        except requests.exceptions.RequestException as exc:
            last_error = exc
            if attempt >= retry_count:
                try:
                    setattr(exc, "_stockagent_response_attempts", network_attempts)
                except Exception:
                    pass
                raise
            delay = _retry_delay_seconds(None, attempt, retry_backoff)
            limiter.defer(delay)
            time.sleep(delay)

    if last_error is not None:
        try:
            setattr(last_error, "_stockagent_response_attempts", network_attempts)
        except Exception:
            pass
        raise last_error
    raise RuntimeError(f"HTTP request failed without response: {url}")


def _retry_delay_seconds(
    response: requests.Response | None, attempt: int, retry_backoff: float
) -> float:
    retry_after_seconds: float | None = None
    if response is not None:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                retry_after_seconds = max(0.0, float(retry_after))
            except ValueError:
                pass
        if _response_is_tw_public_security_block(response):
            return max(
                TW_PUBLIC_WAF_COOLDOWN_SECONDS,
                retry_after_seconds or 0.0,
                max(0.0, float(retry_backoff)) * (2**attempt),
            )
        if retry_after_seconds is not None:
            return min(60.0, retry_after_seconds)
        if response.status_code == 307 and not response.headers.get("Location"):
            return min(120.0, 30.0 * (2**attempt))
    return max(0.0, float(retry_backoff)) * (2**attempt)


def _response_is_tw_public_security_block(response: requests.Response) -> bool:
    if int(response.status_code) not in {307, 403}:
        return False
    content = bytes(getattr(response, "content", b""))[:4096]
    text = content.decode("utf-8", errors="ignore").lower()
    return (
        "for security reasons" in text
        or "page can not be accessed" in text
        or "安全性考量" in text
    )


def _decode_bytes(raw: bytes) -> tuple[str, str]:
    for encoding in ("utf-8-sig", "utf-8", "cp950", "big5", "latin1"):
        try:
            return raw.decode(encoding), encoding
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace"), "utf-8-replace"


def _decode_tpex_archive_html(raw: bytes) -> str:
    # The official archive is Big5/CP950. Mixing an edge-injected UTF-8 script
    # or replacement bytes into the receipt destroys names and numeric cells;
    # fail closed so resume refetches the immutable date instead of persisting
    # mojibake or U+FFFD into a parser-versioned partial.
    try:
        return raw.decode("cp950")
    except UnicodeDecodeError as exc:
        raise HistoricalResponseError(
            "official TPEx archive contains lossy Unicode replacement markers"
        ) from exc


def _decode_tpex_daily_archive_html(raw: bytes) -> tuple[str, bool]:
    """Decode legacy quotes while isolating narrowly evidenced permanent damage."""

    try:
        return raw.decode("cp950"), b"\xef\xbf\xbd" in raw
    except UnicodeDecodeError:
        # A fixed set of official 2004 receipts permanently contains replacement
        # bytes in security names and a few byte-pattern-recoverable labels.
        # Symbols, quote values, and every unknown damaged token are validated
        # separately before acceptance.
        return raw.decode("cp950", errors="replace"), True


def _frame_from_records(records: list[dict[str, Any]]) -> pl.DataFrame:
    if not records:
        return pl.DataFrame()
    normalized: list[dict[str, str]] = []
    keys: list[str] = []
    seen: set[str] = set()
    for row in records:
        clean: dict[str, str] = {}
        for key, value in row.items():
            name = _strip_html(key)
            if name not in seen:
                seen.add(name)
                keys.append(name)
            clean[name] = _strip_html(value)
        normalized.append(clean)
    rows = [{key: row.get(key, "") for key in keys} for row in normalized]
    return pl.DataFrame(rows, schema={key: pl.Utf8 for key in keys})


def _append_common_columns(
    frame: pl.DataFrame,
    spec: DatasetSpec,
    *,
    fetched_at: str,
    url: str,
    as_of_date: str | None = None,
    resource: str | None = None,
) -> pl.DataFrame:
    if frame.is_empty():
        return frame
    expressions = [
        pl.lit(spec.name).alias("_dataset"),
        pl.lit(spec.source).alias("_source"),
        pl.lit(fetched_at).alias("_downloaded_at_utc"),
        pl.lit(url).alias("_url"),
    ]
    if as_of_date is not None:
        # Every current-only snapshot needs an explicit vintage key even when
        # the provider also supplies a report/data date. The provider date
        # identifies the subject period; _as_of_date records when these exact
        # bytes first became observable to this archive.
        expressions.append(pl.lit(as_of_date).alias("_as_of_date"))
        if DATE_COLUMN not in frame.columns:
            expressions.append(pl.lit(as_of_date).alias(DATE_COLUMN))
    if resource is not None:
        expressions.append(pl.lit(resource).alias("_resource"))
    return frame.with_columns(expressions)


def twse_report_trade_totals(row) -> tuple[int, int, int] | None:
    """Exact unrounded (shares, prints, TWD), or None if any cell is unknown."""
    values = [str(row.get(field, "")).strip().replace(",", "") for field in TWSE_ODDLOT_TOTAL_COLUMNS]
    if not all(value.isascii() and value.isdecimal() for value in values):
        return None
    shares, prints, twd = map(int, values)
    return (shares, prints, twd) if (0 < prints <= shares and twd > 0) or shares == prints == twd == 0 else None


def _parse_json_table_payload(
    payload: Any, spec: DatasetSpec, request_date: date
) -> pl.DataFrame:
    records: list[dict[str, Any]] = []
    iso_date = request_date.isoformat()
    if isinstance(payload, list):
        for idx, row in enumerate(payload):
            if isinstance(row, dict):
                records.append(
                    {
                        **row,
                        DATE_COLUMN: row.get(DATE_COLUMN, iso_date),
                        "_row_index": idx,
                    }
                )
        return _frame_from_records(records)

    if not isinstance(payload, dict):
        return pl.DataFrame()

    if (
        str(payload.get("stat", "")).upper() not in {"", "OK"}
        and str(payload.get("stat", "")).lower() != "ok"
    ):
        return pl.DataFrame()

    title = _strip_html(payload.get("title", ""))
    fields = payload.get("fields")
    data = payload.get("data")
    if isinstance(fields, list) and isinstance(data, list):
        if spec.name in TWSE_ODDLOT_REPORTS:
            data = data[:-1]  # already verified against the official totals row
        normalized_fields = _normalize_historical_json_fields(spec, fields)
        _validate_day_trade_json_table_schema(
            spec=spec,
            request_date=request_date,
            fields=normalized_fields,
            data=data,
            container=payload,
            table_index=0,
        )
        rows = _records_from_fields_data(
            fields=normalized_fields,
            data=data,
            iso_date=iso_date,
            table_title=title,
            table_index=0,
        )
        return _frame_from_records(rows)

    tables = payload.get("tables")
    if not isinstance(tables, list):
        return pl.DataFrame()

    for table_index, table in enumerate(tables):
        if not isinstance(table, dict):
            continue
        table_title = _strip_html(table.get("title", title))
        if not _table_matches(spec.table_mode, table_title):
            continue
        table_fields = table.get("fields")
        table_data = table.get("data")
        if not isinstance(table_fields, list) or not isinstance(table_data, list):
            continue
        normalized_fields = _normalize_historical_json_fields(spec, table_fields)
        _validate_day_trade_json_table_schema(
            spec=spec,
            request_date=request_date,
            fields=normalized_fields,
            data=table_data,
            container=table,
            table_index=table_index,
        )
        records.extend(
            _records_from_fields_data(
                fields=normalized_fields,
                data=table_data,
                iso_date=iso_date,
                table_title=table_title,
                table_index=table_index,
            )
        )
    return _frame_from_records(records)


def _normalize_historical_json_fields(
    spec: DatasetSpec,
    fields: list[Any],
) -> list[Any]:
    if spec.name in DAY_TRADE_ELIGIBILITY_DATASETS:
        return [re.sub(r"\s+", "", _strip_html(field)) for field in fields]
    stripped = tuple(_strip_html(field) for field in fields)
    if (
        spec.name == "tpex_institutional_trades"
        and stripped == TPEX_INSTITUTIONAL_GROUPED_SOURCE_FIELDS
    ):
        return list(TPEX_INSTITUTIONAL_GROUPED_CANONICAL_FIELDS)
    return fields


def _validate_day_trade_json_table_schema(
    *,
    spec: DatasetSpec,
    request_date: date,
    fields: list[Any],
    data: list[Any],
    container: dict[str, Any],
    table_index: int,
) -> None:
    """Validate the raw selected-table shape before absent cells are materialized.

    Empty strings are legitimate official sell-first markers, so a short list
    row must never be padded with ``""``: doing so would turn a missing field
    into legal permission.  Declared totals are also part of the immutable raw
    receipt contract because a syntactically valid partial response is not a
    complete point-in-time eligibility list.
    """

    if spec.name not in DAY_TRADE_ELIGIBILITY_DATASETS:
        return
    normalized_fields = tuple(_strip_html(field) for field in fields)
    if len(normalized_fields) != len(set(normalized_fields)):
        raise HistoricalResponseError(
            f"official response contains duplicate fields for {spec.name} "
            f"table {table_index}"
        )
    required_fields = set(HISTORICAL_REQUIRED_COLUMNS[spec.name])
    sell_first_regime = request_date >= date(2014, 6, 30)
    if sell_first_regime:
        required_fields.add("暫停現股賣出後現款買進當沖註記")
    missing_fields = sorted(required_fields - set(normalized_fields))
    if missing_fields:
        raise HistoricalResponseError(
            f"official response missing required fields for {spec.name}: "
            + ",".join(missing_fields)
        )

    suspension_field = "暫停現股賣出後現款買進當沖註記"
    suspension_index = (
        normalized_fields.index(suspension_field)
        if suspension_field in normalized_fields
        else None
    )
    expected_width = len(normalized_fields)
    for row_index, row in enumerate(data):
        if isinstance(row, list):
            if len(row) != expected_width:
                raise HistoricalResponseError(
                    f"official response row width mismatch for {spec.name} "
                    f"table={table_index} row={row_index}: "
                    f"expected={expected_width} actual={len(row)}"
                )
            if (
                sell_first_regime
                and suspension_index is not None
                and row[suspension_index] is None
            ):
                raise HistoricalResponseError(
                    f"official response contains a null day-trade sell-first "
                    f"suspension marker for {spec.name} table={table_index} "
                    f"row={row_index}"
                )
            continue
        if isinstance(row, dict):
            normalized_row = {_strip_html(key): value for key, value in row.items()}
            row_fields = set(normalized_row)
            missing_row_fields = sorted(required_fields - row_fields)
            if missing_row_fields:
                raise HistoricalResponseError(
                    f"official response dict row missing required fields for "
                    f"{spec.name} table={table_index} row={row_index}: "
                    + ",".join(missing_row_fields)
                )
            if (
                sell_first_regime
                and suspension_field in normalized_row
                and normalized_row[suspension_field] is None
            ):
                raise HistoricalResponseError(
                    f"official response contains a null day-trade sell-first "
                    f"suspension marker for {spec.name} table={table_index} "
                    f"row={row_index}"
                )
            continue
        raise HistoricalResponseError(
            f"official response contains a non-row value for {spec.name} "
            f"table={table_index} row={row_index}"
        )

    for total_key in ("total", "totalCount"):
        if total_key not in container:
            continue
        raw_total = container[total_key]
        if isinstance(raw_total, bool):
            declared_total = None
        elif isinstance(raw_total, int):
            declared_total = raw_total
        elif isinstance(raw_total, float) and raw_total.is_integer():
            declared_total = int(raw_total)
        elif isinstance(raw_total, str) and re.fullmatch(
            r"[0-9]+", raw_total.strip().replace(",", "")
        ):
            declared_total = int(raw_total.strip().replace(",", ""))
        else:
            declared_total = None
        if declared_total is None or declared_total < 0:
            raise HistoricalResponseError(
                f"official response {total_key} is not a non-negative integer "
                f"for {spec.name} table={table_index}: {raw_total!r}"
            )
        if declared_total != len(data):
            raise HistoricalResponseError(
                f"official response {total_key} does not match data rows for "
                f"{spec.name} table={table_index}: "
                f"declared={declared_total} actual={len(data)}"
            )


def _normalize_tpex_price_cell(value: str) -> str:
    # TPEx decorated prices at the upper/lower limit with several generations
    # of glyphs.  The glyph is metadata, not part of the numeric price.
    return re.sub(r"^[♁☉⊕⊙]\s*", "", str(value).strip())


def _tpex_split_change(direction: str, magnitude: str) -> str:
    direction = str(direction).strip()
    magnitude = str(magnitude).strip()
    if direction in {"▽", "-"}:
        return f"-{magnitude}"
    if direction in {"△", "+"}:
        return f"+{magnitude}"
    return magnitude


def _tpex_quote_row_numeric_cell_count(cells: list[str]) -> int:
    count = 0
    for value in cells:
        normalized = re.sub(r"[\s,]", "", _normalize_tpex_price_cell(value))
        try:
            float(normalized)
        except (TypeError, ValueError):
            continue
        count += 1
    return count


def _tpex_name_has_decode_damage(value: str) -> bool:
    text = str(value)
    return "\ufffd" in text or "ï¿½" in text or "嚙" in text


TPEX_DAMAGED_CHANGE_RECOVERY = {
    # These exact renderings retain distinct surviving CP950 byte patterns.
    # In particular, ASCII 0x76 ("v") uniquely distinguishes 權 in the two
    # affected labels; this is a byte-level recovery, not a price-based guess.
    "嚙踝蕭嚙緞": "除權",
    "嚙踝蕭嚙踝蕭": "除息",
    "嚙踝蕭嚙緞嚙踝蕭": "除權息",
}
TPEX_CHANGE_RECOVERY_STATUS = (
    "official_receipt_change_recovered_from_cp950_byte_pattern"
)


def _parse_tpex_daily_quotes_html(
    raw_html: str,
    request_date: date,
    *,
    lossy_name_receipt: bool = False,
) -> pl.DataFrame:
    records: list[dict[str, str]] = []
    for raw_row in HTML_ROW_START_PATTERN.split(raw_html)[1:]:
        raw_row = raw_row.split("</tr>", 1)[0]
        cells = [
            _strip_html(value) for value in HTML_CELL_START_PATTERN.split(raw_row)[1:]
        ]
        width = len(cells)
        expected_code_index = 1 if width == 27 else 0
        supported_width = width in {17, 18, 19, 26, 27}
        looks_like_quote = _tpex_quote_row_numeric_cell_count(cells) >= 5
        if looks_like_quote and not supported_width:
            raise HistoricalResponseError(
                f"legacy TPEx daily quote row has unsupported width={width}"
            )
        if supported_width and looks_like_quote:
            candidate_code = cells[expected_code_index].strip().upper()
            if re.fullmatch(r"[0-9A-Z]{4,6}", candidate_code) is None:
                raise HistoricalResponseError(
                    "legacy TPEx daily quote row has a malformed security code: "
                    f"{candidate_code!r}"
                )

        if width == 27 and re.fullmatch(r"[0-9A-Z]{4,6}", cells[1].upper()):
            code, name = cells[1], cells[3]
            (
                close,
                change,
                open_price,
                high,
                low,
                average,
                volume,
                amount,
                trades,
                last_bid,
                last_ask,
            ) = (
                cells[5],
                cells[7],
                cells[9],
                cells[11],
                cells[13],
                cells[15],
                cells[17],
                cells[19],
                cells[21],
                cells[23],
                cells[25],
            )
            shares = reference = limit_up = limit_down = ""
        elif width == 26 and re.fullmatch(r"[0-9A-Z]{4,6}", cells[0].upper()):
            # The late Oracle report removed the leading spacer but retained
            # an empty cell after each real value.
            code, name = cells[0], cells[2]
            (
                close,
                change,
                open_price,
                high,
                low,
                average,
                volume,
                amount,
                trades,
                last_bid,
                last_ask,
            ) = (
                cells[4],
                cells[6],
                cells[8],
                cells[10],
                cells[12],
                cells[14],
                cells[16],
                cells[18],
                cells[20],
                cells[22],
                cells[24],
            )
            shares = reference = limit_up = limit_down = ""
        elif width == 19:
            code, name = cells[0], cells[1]
            change = _tpex_split_change(cells[4], cells[5])
            (
                close,
                open_price,
                high,
                low,
                average,
                volume,
                amount,
                trades,
                last_bid,
                last_ask,
                shares,
                reference,
                limit_up,
                limit_down,
            ) = (
                cells[3],
                cells[6],
                cells[7],
                cells[8],
                cells[9],
                cells[10],
                cells[11],
                cells[12],
                cells[13],
                cells[14],
                cells[15],
                cells[16],
                cells[17],
                cells[18],
            )
        elif width == 18 and cells[2].strip() not in {
            "",
            "⊕",
            "⊙",
            "♁",
            "☉",
        }:
            # In the 2004-10-28 generation, the change direction and magnitude
            # occupy separate cells but the close has no leading spacer.
            code, name = cells[0], cells[1]
            change = _tpex_split_change(cells[3], cells[4])
            (
                close,
                open_price,
                high,
                low,
                average,
                volume,
                amount,
                trades,
                last_bid,
                last_ask,
                shares,
                reference,
                limit_up,
                limit_down,
            ) = (
                cells[2],
                cells[5],
                cells[6],
                cells[7],
                cells[8],
                cells[9],
                cells[10],
                cells[11],
                cells[12],
                cells[13],
                cells[14],
                cells[15],
                cells[16],
                cells[17],
            )
        elif width == 18:
            # The following generation restored a status/spacer cell before
            # close while keeping the change in one cell.  A status glyph can
            # be present in that spacer, so branch on the change cell rather
            # than assuming it is empty.
            code, name = cells[0], cells[1]
            (
                close,
                change,
                open_price,
                high,
                low,
                average,
                volume,
                amount,
                trades,
                last_bid,
                last_ask,
                shares,
                reference,
                limit_up,
                limit_down,
            ) = (
                cells[3],
                cells[4],
                cells[5],
                cells[6],
                cells[7],
                cells[8],
                cells[9],
                cells[10],
                cells[11],
                cells[12],
                cells[13],
                cells[14],
                cells[15],
                cells[16],
                cells[17],
            )
        elif width == 17:
            code, name = cells[0], cells[1]
            (
                close,
                change,
                open_price,
                high,
                low,
                average,
                volume,
                amount,
                trades,
                last_bid,
                last_ask,
                shares,
                reference,
                limit_up,
                limit_down,
            ) = (
                cells[2],
                cells[3],
                cells[4],
                cells[5],
                cells[6],
                cells[7],
                cells[8],
                cells[9],
                cells[10],
                cells[11],
                cells[12],
                cells[13],
                cells[14],
                cells[15],
                cells[16],
            )
        else:
            continue
        if re.fullmatch(r"[0-9A-Z]{4,6}", code.upper()) is None:
            continue
        (
            close,
            open_price,
            high,
            low,
            average,
            last_bid,
            last_ask,
            reference,
            limit_up,
            limit_down,
        ) = (
            _normalize_tpex_price_cell(value)
            for value in (
                close,
                open_price,
                high,
                low,
                average,
                last_bid,
                last_ask,
                reference,
                limit_up,
                limit_down,
            )
        )
        change_decode_status = ""
        if lossy_name_receipt and change in TPEX_DAMAGED_CHANGE_RECOVERY:
            change = TPEX_DAMAGED_CHANGE_RECOVERY[change]
            change_decode_status = TPEX_CHANGE_RECOVERY_STATUS
        records.append(
            {
                DATE_COLUMN: request_date.isoformat(),
                "代號": code.upper(),
                "名稱": name,
                "收盤": close,
                "漲跌": change,
                "開盤": open_price,
                "最高": high,
                "最低": low,
                "均價": average,
                "成交股數": volume,
                "成交金額(元)": amount,
                "成交筆數": trades,
                "最後買價": last_bid,
                "最後賣價": last_ask,
                "發行股數": shares,
                "次日參考價": reference,
                "次日漲停價": limit_up,
                "次日跌停價": limit_down,
                "_change_decode_status": change_decode_status,
                "_name_decode_status": (
                    "official_receipt_name_bytes_unrecoverable"
                    if lossy_name_receipt or _tpex_name_has_decode_damage(name)
                    else ""
                ),
                "_table_title": "上櫃股票每日收盤行情",
            }
        )
    return _frame_from_records(records)


def _validate_tpex_daily_numeric_cells(
    frame: pl.DataFrame,
    *,
    lossy_name_receipt: bool = False,
) -> pl.DataFrame:
    if frame.is_empty():
        return frame

    average_sentinels = {"註", "嚙踝蕭"}
    average_text = pl.col("均價").cast(pl.Utf8, strict=False).str.strip_chars()
    sentinel_rows = frame.filter(average_text.is_in(sorted(average_sentinels)))
    for row in sentinel_rows.iter_rows(named=True):
        average = str(row.get("均價", "")).strip()
        if average != "註" and not lossy_name_receipt:
            raise HistoricalResponseError(
                "official TPEx daily average-note damage is not confined to a lossy receipt"
            )

        def zero(column: str) -> bool:
            try:
                return float(str(row.get(column, "")).replace(",", "").strip()) == 0.0
            except (TypeError, ValueError):
                return False

        if not all(
            zero(column)
            for column in (
                "收盤",
                "開盤",
                "最高",
                "最低",
                "成交股數",
                "成交金額(元)",
                "成交筆數",
                "漲跌",
            )
        ):
            raise HistoricalResponseError(
                "official TPEx daily average-note sentinel violates the exact zero-trade gate"
            )

    if sentinel_rows.height:
        frame = frame.with_columns(
            pl.when(average_text.is_in(sorted(average_sentinels)))
            .then(pl.lit("註"))
            .otherwise(pl.col("均價"))
            .alias("均價")
        )

    # Permanently damaged names and the exact v11 recovered change labels have
    # already been isolated with row provenance. Every remaining parsed cell,
    # including unknown change tokens and symbols, stays fail-closed.
    for column in frame.columns:
        if column in {"名稱", "_name_decode_status"}:
            continue
        damaged = [
            value
            for value in frame.get_column(column).cast(pl.Utf8, strict=False).to_list()
            if _tpex_name_has_decode_damage(value)
        ]
        if damaged:
            raise HistoricalResponseError(
                f"official TPEx daily column {column!r} contains lossy decode damage: "
                f"{damaged[:3]}"
            )

    placeholders = ["", "-", "--", "---", "----", "—", "NA", "N/A"]
    numeric_columns = (
        "收盤",
        "開盤",
        "最高",
        "最低",
        "均價",
        "成交股數",
        "成交金額(元)",
        "成交筆數",
        "最後買價",
        "最後賣價",
        "發行股數",
        "次日參考價",
        "次日漲停價",
        "次日跌停價",
    )
    for column in numeric_columns:
        if column not in frame.columns:
            continue
        text = pl.col(column).cast(pl.Utf8, strict=False).str.strip_chars()
        allowed_placeholders = placeholders + (["註"] if column == "均價" else [])
        invalid = frame.filter(
            ~text.is_in(allowed_placeholders)
            & text.str.replace_all(",", "").cast(pl.Float64, strict=False).is_null()
        )
        if invalid.height:
            examples = invalid.get_column(column).head(3).to_list()
            raise HistoricalResponseError(
                f"official TPEx daily numeric column {column!r} contains "
                f"unparseable values: {examples}"
            )

    change = pl.col("漲跌").cast(pl.Utf8, strict=False).str.strip_chars()
    numeric_change = (
        change.str.replace_all(r"\s+", "")
        .str.replace_all(",", "")
        .cast(pl.Float64, strict=False)
    )
    invalid_change = frame.filter(
        ~change.is_in(["---", "除權", "除息", "除權息"]) & numeric_change.is_null()
    )
    if invalid_change.height:
        examples = invalid_change.get_column("漲跌").head(3).to_list()
        raise HistoricalResponseError(
            f"official TPEx daily change column contains unparseable values: {examples}"
        )
    return frame


def _tpex_legacy_html_rows(raw_html: str) -> list[list[str]]:
    """Extract malformed legacy TPEx table rows without requiring valid HTML."""

    row_starts = list(HTML_ROW_CAPTURE_PATTERN.finditer(raw_html))
    rows: list[list[str]] = []
    for row_index, row_match in enumerate(row_starts):
        row_end = (
            row_starts[row_index + 1].start()
            if row_index + 1 < len(row_starts)
            else len(raw_html)
        )
        raw_row = raw_html[row_match.end() : row_end].split("</tr>", 1)[0]
        cell_starts = list(HTML_CELL_CAPTURE_PATTERN.finditer(raw_row))
        if not cell_starts:
            continue
        cells: list[tuple[str, str]] = []
        for cell_index, cell_match in enumerate(cell_starts):
            cell_end = (
                cell_starts[cell_index + 1].start()
                if cell_index + 1 < len(cell_starts)
                else len(raw_row)
            )
            cells.append(
                (
                    cell_match.group("attrs").lower(),
                    _strip_html(raw_row[cell_match.end() : cell_end]),
                )
            )
        row_has_body_class = "table-body" in row_match.group("attrs").lower()
        body_cells = [value for attrs, value in cells if "table-body" in attrs]
        width_cells = [
            value
            for attrs, value in cells
            if re.search(r"\bwidth\s*=", attrs, re.IGNORECASE)
        ]
        if row_has_body_class:
            selected = [value for _attrs, value in cells]
        elif width_cells and re.fullmatch(
            r"[0-9A-Z]{4,6}",
            width_cells[0].strip().upper(),
        ):
            selected = width_cells
        elif body_cells:
            selected = body_cells
        elif cells and re.fullmatch(
            r"[0-9A-Z]{4,6}",
            cells[0][1].strip().upper(),
        ):
            # The 2004 margin archive has no row/cell CSS markers and a real
            # trailing note cell that is usually blank. Preserve every cell so
            # the note remains in its canonical position.
            selected = [value for _attrs, value in cells]
        else:
            # Some Oracle Report rows omit all CSS classes. Their spacer cells
            # have no width, while every real data cell has one. Keep width
            # cells even when their value is blank so column positions survive.
            selected = width_cells or [value for _attrs, value in cells if value]
        if selected:
            rows.append(selected)
    return rows


def _parse_roc_compact_date(value: str) -> date:
    compact = re.sub(r"\D", "", value)
    if len(compact) not in {6, 7}:
        raise ValueError(f"invalid ROC compact date: {value!r}")
    year = int(compact[:-4]) + 1911
    return date(year, int(compact[-4:-2]), int(compact[-2:]))


def _tpex_archive_declared_dates(raw_html: str, response_kind: str) -> set[date]:
    text = _strip_html_with_tag_boundaries(raw_html)
    if response_kind == "tpex_institutional_archive_html":
        return _declared_dates_from_text(text)
    declared: set[date] = set()
    for compact in re.findall(
        r"(?:資料日期|交易日期)\s*[:：]?\s*(\d{6,7})(?!\d)",
        text,
    ):
        try:
            declared.add(_parse_roc_compact_date(compact))
        except ValueError:
            continue
    for roc_year, month, day in re.findall(
        r"(?:資料日期|交易日期)\s*[:：]?\s*(\d{2,3})\s*年\s*"
        r"(\d{1,2})\s*月\s*(\d{1,2})\s*日",
        text,
    ):
        try:
            declared.add(date(int(roc_year) + 1911, int(month), int(day)))
        except ValueError:
            continue
    if declared:
        return declared

    if response_kind == "archive_html":
        # A fixed set of 2004 daily-quote receipts has permanently damaged
        # Chinese labels, but repeats the compact ROC date in this exact
        # official report header cell.  Bind all matching cells to one
        # consensus date; the caller still requires it to equal the requested
        # date.  The strict attribute signature prevents six-character stock
        # codes in data rows from being interpreted as dates.
        cell_starts = list(HTML_CELL_CAPTURE_PATTERN.finditer(raw_html))
        for cell_index, cell_match in enumerate(cell_starts):
            attrs = cell_match.group("attrs")

            def attr_value(name: str) -> str | None:
                match = re.search(
                    rf"\b{re.escape(name)}\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^\s>]+))",
                    attrs,
                    flags=re.IGNORECASE,
                )
                if match is None:
                    return None
                return next(
                    (value for value in match.groups() if value is not None),
                    None,
                )

            css_classes = (attr_value("class") or "").lower().split()
            if not (
                attr_value("width") == "71"
                and attr_value("colspan") == "5"
                and attr_value("rowspan") == "2"
                and "table-body-right" in css_classes
            ):
                continue
            cell_end = (
                cell_starts[cell_index + 1].start()
                if cell_index + 1 < len(cell_starts)
                else len(raw_html)
            )
            body = raw_html[cell_match.end() : cell_end]
            compact_tokens = re.findall(
                r"<tt\b[^>]*>\s*(\d{6,7})\s*</tt>",
                body,
                flags=re.IGNORECASE,
            )
            if len(compact_tokens) != 1:
                raise HistoricalResponseError(
                    "official TPEx daily archive has a malformed styled date header"
                )
            try:
                declared.add(_parse_roc_compact_date(compact_tokens[0]))
            except ValueError as exc:
                raise HistoricalResponseError(
                    "official TPEx daily archive has an invalid styled ROC date"
                ) from exc
        if declared:
            return declared

    # The later margin archive renders its ROC date in a standalone header
    # cell without a preceding label. Limit this fallback to explicitly styled
    # header/date cells so six-character security codes are never dates.
    for cell_match in re.finditer(
        r"<td\b(?P<attrs>[^>]*)>(?P<body>.*?)(?=<td\b|</tr>|<tr\b|$)",
        raw_html,
        flags=re.IGNORECASE | re.DOTALL,
    ):
        attrs = cell_match.group("attrs").lower()
        if "table-head" not in attrs and "table-date" not in attrs:
            continue
        compact = _strip_html(cell_match.group("body"))
        if re.fullmatch(r"\d{6,7}", compact) is None:
            continue
        try:
            declared.add(_parse_roc_compact_date(compact))
        except ValueError:
            continue
    if declared:
        return declared

    # The first 16-cell margin report generation writes the compact ROC date
    # in the right-hand cell of its unit/date header. Keep the exact attribute
    # signature so a six-character symbol in a data row can never satisfy this
    # fallback.
    if response_kind == "tpex_margin_archive_html":
        for cell_match in re.finditer(
            r"<td\b(?P<attrs>[^>]*)>(?P<body>.*?)(?=<td\b|</tr>|<tr\b|$)",
            raw_html,
            flags=re.IGNORECASE | re.DOTALL,
        ):
            attrs = cell_match.group("attrs")

            def has_exact_attr(name: str, expected: str) -> bool:
                match = re.search(
                    rf"\b{re.escape(name)}\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^\s>]+))",
                    attrs,
                    flags=re.IGNORECASE,
                )
                if match is None:
                    return False
                value = next(
                    (item for item in match.groups() if item is not None),
                    "",
                )
                return value.strip().lower() == expected

            if not (
                has_exact_attr("align", "right")
                and has_exact_attr("valign", "center")
                and has_exact_attr("colspan", "14")
            ):
                continue
            compact = _strip_html(cell_match.group("body"))
            if re.fullmatch(r"\d{6,7}", compact) is None:
                continue
            try:
                declared.add(_parse_roc_compact_date(compact))
            except ValueError:
                continue
    return declared


def _require_tpex_archive_identity(
    spec: DatasetSpec,
    request_date: date,
    raw_html: str,
    response_kind: str,
    title_markers: tuple[str, ...],
) -> str:
    text = _strip_html_with_tag_boundaries(raw_html)
    matched_title = next((title for title in title_markers if title in text), None)
    if matched_title is None:
        raise HistoricalResponseError(
            f"official TPEx archive title mismatch for {spec.name}"
        )
    declared_dates = _tpex_archive_declared_dates(raw_html, response_kind)
    if not declared_dates:
        raise HistoricalResponseError(
            f"official TPEx archive declares no date for {spec.name}"
        )
    _validate_historical_response_date(spec, request_date, declared_dates)
    return matched_title


def _legacy_records_from_rows(
    rows: list[list[str]],
    *,
    allowed_widths: set[int],
) -> list[tuple[str, list[str]]]:
    output: list[tuple[str, list[str]]] = []
    seen_symbols: set[str] = set()
    for cells in rows:
        if not cells:
            continue
        symbol = cells[0].strip().upper()
        if re.fullmatch(r"[0-9A-Z]{4,6}", symbol) is None:
            continue
        if len(cells) not in allowed_widths:
            raise HistoricalResponseError(
                f"legacy TPEx data row has {len(cells)} cells; "
                f"expected one of {sorted(allowed_widths)} for symbol={symbol}"
            )
        if symbol in seen_symbols:
            raise HistoricalResponseError(
                f"legacy TPEx response contains duplicate symbol={symbol}"
            )
        seen_symbols.add(symbol)
        normalized = list(cells)
        normalized[0] = symbol
        output.append((symbol, normalized))
    return output


TPEX_MARGIN_CANONICAL_COLUMNS = (
    "代號",
    "名稱",
    "前資餘額(張)",
    "資買",
    "資賣",
    "現償",
    "資餘額",
    "資屬證金",
    "資使用率(%)",
    "資限額",
    "前券餘額(張)",
    "券賣",
    "券買",
    "券償",
    "券餘額",
    "券屬證金",
    "券使用率(%)",
    "券限額",
    "資券相抵(張)",
    "備註",
)
TPEX_MARGIN_ARCHIVE_COLUMNS_BY_WIDTH = {
    13: (
        "代號",
        "名稱",
        "前資餘額(張)",
        "資買",
        "資賣",
        "現償",
        "資餘額",
        "資限額",
        "前券餘額(張)",
        "券賣",
        "券買",
        "券償",
        "券餘額",
    ),
    16: (
        "代號",
        "名稱",
        "前資餘額(張)",
        "資買",
        "資賣",
        "現償",
        "資餘額",
        "資屬證金",
        "資限額",
        "前券餘額(張)",
        "券賣",
        "券買",
        "券償",
        "券餘額",
        "券屬證金",
        "備註",
    ),
    17: (
        "代號",
        "名稱",
        "前資餘額(張)",
        "資買",
        "資賣",
        "現償",
        "資餘額",
        "資屬證金",
        "資限額",
        "前券餘額(張)",
        "券賣",
        "券買",
        "券償",
        "券餘額",
        "券屬證金",
        "資券相抵(張)",
        "備註",
    ),
}


def _strip_archive_component_parentheses(value: str) -> str:
    stripped = value.strip()
    match = re.fullmatch(r"\(([^()]*)\)", stripped)
    return match.group(1).strip() if match else stripped


def _parse_tpex_margin_archive_html(
    raw_html: str,
    request_date: date,
    spec: DatasetSpec,
) -> pl.DataFrame:
    title = _require_tpex_archive_identity(
        spec,
        request_date,
        raw_html,
        "tpex_margin_archive_html",
        ("融資融券餘額彙總表", "上櫃股票融資融券餘額"),
    )
    parsed_rows = _legacy_records_from_rows(
        _tpex_legacy_html_rows(raw_html),
        allowed_widths=set(TPEX_MARGIN_ARCHIVE_COLUMNS_BY_WIDTH),
    )
    records: list[dict[str, Any]] = []
    for row_index, (_symbol, cells) in enumerate(parsed_rows):
        source_columns = TPEX_MARGIN_ARCHIVE_COLUMNS_BY_WIDTH[len(cells)]
        record = {column: "" for column in TPEX_MARGIN_CANONICAL_COLUMNS}
        record.update(dict(zip(source_columns, cells, strict=True)))
        for column in ("資屬證金", "券屬證金"):
            record[column] = _strip_archive_component_parentheses(record[column])
        record.update(
            {
                DATE_COLUMN: request_date.isoformat(),
                "_table_title": title,
                "_table_index": 0,
                "_row_index": row_index,
            }
        )
        records.append(record)
    return _frame_from_records(records)


TPEX_INSTITUTIONAL_ARCHIVE_COLUMNS = (
    "代號",
    "名稱",
    "外資及陸資買股數",
    "外資及陸資賣股數",
    "外資及陸資淨買股數",
    "投信買進股數",
    "投信賣股數",
    "投信淨買股數",
    "自營商買股數",
    "自營商賣股數",
    "自營淨買股數",
    "三大法人買賣超股數",
)


def _parse_tpex_institutional_archive_html(
    raw_html: str,
    request_date: date,
    spec: DatasetSpec,
) -> pl.DataFrame:
    title = _require_tpex_archive_identity(
        spec,
        request_date,
        raw_html,
        "tpex_institutional_archive_html",
        ("三大法人日交易資訊",),
    )
    parsed_rows = _legacy_records_from_rows(
        _tpex_legacy_html_rows(raw_html),
        allowed_widths={len(TPEX_INSTITUTIONAL_ARCHIVE_COLUMNS)},
    )
    records: list[dict[str, Any]] = []
    for row_index, (_symbol, cells) in enumerate(parsed_rows):
        record = dict(zip(TPEX_INSTITUTIONAL_ARCHIVE_COLUMNS, cells, strict=True))
        record.update(
            {
                DATE_COLUMN: request_date.isoformat(),
                "_table_title": title,
                "_table_index": 0,
                "_row_index": row_index,
            }
        )
        records.append(record)
    return _frame_from_records(records)


TPEX_VALUATION_CANONICAL_COLUMNS = (
    "股票代號",
    "公司名稱",
    "本益比",
    "每股股利",
    "股利年度",
    "殖利率(%)",
    "股價淨值比",
)


def _parse_tpex_valuation_archive_html(
    raw_html: str,
    request_date: date,
    spec: DatasetSpec,
) -> pl.DataFrame:
    title = _require_tpex_archive_identity(
        spec,
        request_date,
        raw_html,
        "tpex_valuation_archive_html",
        ("上櫃股票個股本益比、股利率、股價淨值比",),
    )
    parsed_rows = _legacy_records_from_rows(
        _tpex_legacy_html_rows(raw_html),
        allowed_widths={5},
    )
    records: list[dict[str, Any]] = []
    for row_index, (_symbol, cells) in enumerate(parsed_rows):
        record = {column: "" for column in TPEX_VALUATION_CANONICAL_COLUMNS}
        record.update(
            {
                "股票代號": cells[0],
                "公司名稱": cells[1],
                "本益比": cells[2],
                "殖利率(%)": cells[3],
                "股價淨值比": cells[4],
                DATE_COLUMN: request_date.isoformat(),
                "_table_title": title,
                "_table_index": 0,
                "_row_index": row_index,
            }
        )
        records.append(record)
    return _frame_from_records(records)


def _tpex_historical_request(day: date, spec: DatasetSpec) -> tuple[str, str]:
    roc_date = f"{day.year - 1911}{day:%m%d}"
    if spec.name == "tpex_daily_ohlcv" and day < date(2007, 1, 1):
        return (
            "https://hist.tpex.org.tw/Hist/STOCK/AFTERTRADING/DAILY_CLOSE_QUOTES/"
            f"RSTA3104_{roc_date}.HTML",
            "archive_html",
        )
    if spec.name == "tpex_daily_ohlcv" and day < date(2007, 7, 2):
        return (
            "https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotesHis"
            f"?date={day:%Y/%m/%d}&response=json",
            "legacy_json_html",
        )
    if spec.name == "tpex_margin_balance" and day < date(2007, 1, 1):
        return (
            "https://hist.tpex.org.tw/Hist/STOCK/MARGIN_TRADING/MARGIN_BALANCE/"
            f"RSTA3106_{roc_date}.html",
            "tpex_margin_archive_html",
        )
    if spec.name == "tpex_daily_valuation" and day < date(2007, 1, 1):
        return (
            "https://hist.tpex.org.tw/Hist/STOCK/AFTERTRADING/PERATIO_ANALYSIS/"
            f"RSTA3103_{roc_date}.HTML",
            "tpex_valuation_archive_html",
        )
    if spec.name == "tpex_institutional_trades":
        if day < date(2007, 1, 1):
            return (
                "https://hist.tpex.org.tw/Hist/STOCK/3INSTI/DAILY_TRADE/"
                f"BIGD{roc_date}S_N.html",
                "tpex_institutional_archive_html",
            )
        if day <= date(2007, 4, 20):
            return (
                "https://hist.tpex.org.tw/hist/stock/3insti/daily_trade/"
                f"BIGD_{roc_date}S_N.html",
                "tpex_institutional_archive_html",
            )
        if day < date(2014, 12, 1):
            return (
                "https://www.tpex.org.tw/www/zh-tw/insti/dailyTradeHis"
                f"?date={day:%Y/%m/%d}&type=Daily&cate=EW&response=json",
                "json",
            )
    assert spec.url_template is not None
    return spec.url_template.format(date=_format_date(day, spec.date_format)), "json"


def _normalize_historical_frame(
    spec: DatasetSpec,
    frame: pl.DataFrame,
) -> pl.DataFrame:
    if frame.is_empty():
        return frame
    if spec.name == "tpex_institutional_trades":
        legacy_net = "自營商淨買股數"
        canonical_net = "自營淨買股數"
        columns = set(frame.columns)
        if legacy_net in columns and canonical_net not in columns:
            frame = frame.rename({legacy_net: canonical_net})
        elif legacy_net in columns and canonical_net in columns:
            frame = frame.with_columns(
                pl.coalesce(
                    pl.col(canonical_net),
                    pl.col(legacy_net),
                ).alias(canonical_net)
            ).drop(legacy_net)
    return frame


def _validate_historical_frame(
    spec: DatasetSpec,
    request_date: date,
    frame: pl.DataFrame,
) -> None:
    if frame.is_empty():
        return
    required = HISTORICAL_REQUIRED_COLUMNS.get(spec.name)
    if not required:
        return
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise HistoricalResponseError(
            f"official response missing required fields for {spec.name}: "
            + ",".join(missing)
        )
    if DATE_COLUMN not in frame.columns:
        raise HistoricalResponseError(
            f"official response missing {DATE_COLUMN!r} for {spec.name}"
        )
    dates = {
        str(value)[:10]
        for value in frame.get_column(DATE_COLUMN).to_list()
        if value is not None
    }
    expected_date = request_date.isoformat()
    if dates != {expected_date}:
        raise HistoricalResponseError(
            f"official parsed rows have wrong dates for {spec.name}: "
            f"requested={expected_date} parsed={sorted(dates)}"
        )
    symbol_column = HISTORICAL_SYMBOL_COLUMNS[spec.name]
    symbols = [
        str(value).strip().upper()
        for value in frame.get_column(symbol_column).to_list()
    ]
    invalid_symbols = [
        symbol for symbol in symbols if re.fullmatch(r"[0-9A-Z]{4,6}", symbol) is None
    ]
    if invalid_symbols:
        raise HistoricalResponseError(
            f"official response contains invalid symbols for {spec.name}: "
            + ",".join(invalid_symbols[:5])
        )
    if len(symbols) != len(set(symbols)):
        raise HistoricalResponseError(
            f"official response contains duplicate symbols for {spec.name}"
        )
    if spec.name in DAY_TRADE_ELIGIBILITY_DATASETS:
        suspension_column = "暫停現股賣出後現款買進當沖註記"
        # Sell-first day trading started on 2014-06-30.  Before that date the
        # official history legitimately omits this field and every security is
        # treated as buy-first-only by the feature builder.  Once the regime is
        # live, absence of the field is ambiguous and must fail closed.
        if request_date >= date(2014, 6, 30) and suspension_column not in frame.columns:
            raise HistoricalResponseError(
                f"official response missing {suspension_column!r} for {spec.name}"
            )
        if suspension_column in frame.columns:
            markers = {
                str(value or "").strip().upper()
                for value in frame.get_column(suspension_column).to_list()
            }
            allowed_markers = {"", "Y", "*", "＊"}
            unknown_markers = sorted(markers - allowed_markers)
            if unknown_markers:
                raise HistoricalResponseError(
                    "official response contains unknown day-trade sell-first "
                    f"suspension markers for {spec.name}: {unknown_markers[:5]}"
                )


def _table_matches(table_mode: str, title: str) -> bool:
    if not table_mode or table_mode == "all":
        return True
    if table_mode.startswith("title_contains:"):
        needle = table_mode.split(":", 1)[1]
        return needle in title
    return True


def _records_from_fields_data(
    *,
    fields: list[Any],
    data: list[Any],
    iso_date: str | None,
    table_title: str,
    table_index: int,
) -> list[dict[str, Any]]:
    columns = _make_unique([str(field) for field in fields])
    records: list[dict[str, Any]] = []
    for row_index, row in enumerate(data):
        if isinstance(row, dict):
            record = dict(row)
        elif isinstance(row, list):
            record = {
                column: row[idx] if idx < len(row) else ""
                for idx, column in enumerate(columns)
            }
        else:
            continue
        if iso_date is not None:
            record[DATE_COLUMN] = iso_date
        record["_table_title"] = table_title
        record["_table_index"] = table_index
        record["_row_index"] = row_index
        records.append(record)
    return records


def _parse_json_bytes(raw: bytes) -> pl.DataFrame:
    text, _encoding = _decode_bytes(raw)
    payload = json.loads(text)
    if isinstance(payload, list):
        return _frame_from_records([row for row in payload if isinstance(row, dict)])
    if isinstance(payload, dict):
        if isinstance(payload.get("data"), list):
            data = payload["data"]
            if any(isinstance(row, list) for row in data):
                fields = payload.get("fields")
                if (not isinstance(fields, list) or not fields
                        or any(not isinstance(field, str) or not field.strip() for field in fields)
                        or any(not isinstance(row, list) or len(row) != len(fields) for row in data)):
                    raise ValueError("JSON row arrays require complete column fields and matching widths")
                records = _records_from_fields_data(
                    fields=fields, data=data, iso_date=None,
                    table_title=str(payload.get("title", "")), table_index=0,
                )
                # A retrospective table carries its original episode fields.
                # Capture/admission dates are attached by the downloader, never
                # guessed from the first date inside its title or row.
                return _frame_from_records(records).with_columns(
                    pl.lit(RESOURCE_JSON_TABLE_PARSER_CONTRACT_VERSION)
                    .alias("_resource_table_parser_version")
                )
            return _frame_from_records(
                [row for row in payload["data"] if isinstance(row, dict)]
            )
        if isinstance(payload.get("Data"), list):
            return _frame_from_records(
                [row for row in payload["Data"] if isinstance(row, dict)]
            )
        return _frame_from_records([payload])
    return pl.DataFrame()


def _parse_csv_bytes(raw: bytes) -> pl.DataFrame:
    text, _encoding = _decode_bytes(raw)
    sample = text[:4096]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
        separator = dialect.delimiter
    except csv.Error:
        separator = ","
    try:
        frame = pl.read_csv(
            io.StringIO(text),
            separator=separator,
            infer_schema_length=0,
            ignore_errors=True,
        )
    except Exception:
        rows = list(csv.reader(io.StringIO(text), delimiter=separator))
        if not rows:
            return pl.DataFrame()
        header = _make_unique(rows[0])
        records = [
            {header[idx]: value for idx, value in enumerate(row[: len(header)])}
            for row in rows[1:]
        ]
        frame = _frame_from_records(records)
    output_columns = _make_unique(
        [
            _strip_polars_duplicate_suffix(_strip_html(column))
            for column in frame.columns
        ]
    )
    return frame.select(
        [
            pl.col(column).cast(pl.Utf8, strict=False).alias(output_columns[idx])
            for idx, column in enumerate(frame.columns)
        ]
    )


CUSTOMS_TRADE_WIRE_CONTRACT = "data_gov_6053_monthly_twd_thousands_v1"


def validate_customs_trade_monthly(raw: bytes) -> dict[str, Any]:
    """Decode the actual 6053 distribution, not an HTTP-200 error page.

    Preserve the official strings and dates; the observer and download owner
    agree on the wire schema. Catalog row counts are not a payload checksum.
    """
    try:
        rows = csv.reader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
        header = next(rows, [])
        needed = ("年度", "月份", "出口總值(新臺幣千元)", "進口總值(新臺幣千元)", "出入超(新臺幣千元)")
        if len(header) != len(set(header)) or not set(needed).issubset(header):
            raise ValueError("6053 distribution lacks unique ROC period and TWD-thousand trade columns")
        indices = tuple(header.index(field) for field in needed)
        periods = set()
        for row in rows:
            if not row:
                continue
            if len(row) != len(header):
                raise ValueError("6053 distribution contains a ragged record")
            year, month, exports, imports, balance = (row[i].strip() for i in indices)
            if (not re.fullmatch(r"[0-9]{1,3}", year) or int(year) == 0
                    or not re.fullmatch(r"[0-9]{1,2}", month) or not 1 <= int(month) <= 12
                    or not all(re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)", v) for v in (exports, imports))
                    or not re.fullmatch(r"-?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)", balance)):
                raise ValueError("6053 distribution has an invalid period or trade value")
            period = int(year), int(month)
            if period in periods:
                raise ValueError("6053 distribution contains a duplicate year/month")
            periods.add(period)
        if not periods:
            raise ValueError("6053 distribution contains no monthly observations")
        year, month = max(periods)
        return {"wire_contract": CUSTOMS_TRADE_WIRE_CONTRACT, "months": len(periods),
                "latest_period": f"{year + 1911:04d}-{month:02d}"}
    except (csv.Error, UnicodeError) as exc:
        raise ValueError("6053 distribution is not a well-formed UTF-8 CSV") from exc


def _strip_polars_duplicate_suffix(column: str) -> str:
    return re.sub(r"_duplicated_\d+$", "", column)


def _parse_xml_bytes(raw: bytes) -> pl.DataFrame:
    text, _encoding = _decode_bytes(raw)
    root = ET.fromstring(text.encode("utf-8"))
    records = _xml_records(root)
    return _frame_from_records(records)


def _xml_records(root: ET.Element) -> list[dict[str, Any]]:
    parent_groups: dict[str, list[ET.Element]] = {}
    for element in root.iter():
        children = [child for child in list(element) if isinstance(child.tag, str)]
        if len(children) < 2:
            continue
        leaf_children = [child for child in children if not list(child)]
        if len(leaf_children) < 2:
            continue
        tag = _local_name(element.tag)
        parent_groups.setdefault(tag, []).append(element)

    candidates = sorted(
        parent_groups.values(),
        key=lambda elems: (len(elems), len(list(elems[0]))),
        reverse=True,
    )
    if candidates:
        rows = [_flatten_xml_record(element) for element in candidates[0]]
        if rows:
            return rows

    rows: list[dict[str, Any]] = []
    for element in root.iter():
        if list(element):
            continue
        text = (element.text or "").strip()
        if text:
            rows.append({"path": _local_name(element.tag), "value": text})
    return rows


def _local_name(tag: Any) -> str:
    text = str(tag)
    if "}" in text:
        return text.rsplit("}", 1)[1]
    return text


def _flatten_xml_record(element: ET.Element) -> dict[str, Any]:
    record: dict[str, Any] = {}
    for child in list(element):
        name = _local_name(child.tag)
        if list(child):
            for key, value in _flatten_xml_record(child).items():
                record[f"{name}.{key}"] = value
        else:
            record[name] = (child.text or "").strip()
    record.update(
        {f"@{_local_name(key)}": value for key, value in element.attrib.items()}
    )
    return record


def _parse_text_bytes(raw: bytes) -> pl.DataFrame:
    text, _encoding = _decode_bytes(raw)
    nonempty = [line for line in text.splitlines() if line.strip()]
    if not nonempty:
        return pl.DataFrame()
    if any("," in line for line in nonempty[:10]):
        try:
            return _parse_csv_bytes(raw)
        except Exception:
            pass
    return pl.DataFrame(
        {"line_number": list(range(1, len(nonempty) + 1)), "line": nonempty}
    )


def _parse_resource_bytes(
    raw: bytes, *, url: str, resource_format: str | None = None
) -> pl.DataFrame:
    fmt = (resource_format or "").strip().lower()
    path = urlparse(url).path.lower()
    if fmt == "json" or path.endswith(".json"):
        return _parse_json_bytes(raw)
    if fmt == "xml" or path.endswith(".xml"):
        return _parse_xml_bytes(raw)
    if fmt == "csv" or path.endswith(".csv"):
        return _parse_csv_bytes(raw)
    if fmt in {"txt", "text"} or path.endswith(".txt"):
        return _parse_text_bytes(raw)
    if fmt in {"zip", "compress file", "壓縮檔"} or path.endswith(".zip"):
        return _parse_zip_bytes(raw)
    content_start = raw[:256].lstrip()
    if content_start.startswith(b"{") or content_start.startswith(b"["):
        return _parse_json_bytes(raw)
    if content_start.startswith(b"<"):
        return _parse_xml_bytes(raw)
    return _parse_text_bytes(raw)


def _parse_zip_bytes(raw: bytes) -> pl.DataFrame:
    frames: list[pl.DataFrame] = []
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        for member in archive.namelist():
            if member.endswith("/"):
                continue
            lower = member.lower()
            if not lower.endswith((".csv", ".json", ".xml", ".txt")):
                continue
            frame = _parse_resource_bytes(archive.read(member), url=member)
            if not frame.is_empty():
                frames.append(
                    frame.with_columns(pl.lit(member).alias("_archive_member"))
                )
    return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()


def _write_raw(
    raw: bytes, raw_dir: Path, dataset: str, suffix: str, stem: str | None = None
) -> Path:
    raw_dir.mkdir(parents=True, exist_ok=True)
    base = _safe_name(stem or dataset)
    path = raw_dir / f"{base}{suffix}"
    with tempfile.NamedTemporaryFile(dir=raw_dir, delete=False) as handle:
        handle.write(raw)
        tmp_path = Path(handle.name)
    os.replace(tmp_path, path)
    return path


def _write_immutable_raw(
    raw: bytes,
    raw_dir: Path,
    dataset: str,
    suffix: str,
    stem: str | None = None,
) -> Path:
    """Atomically create a raw receipt without ever replacing prior bytes."""

    raw_dir.mkdir(parents=True, exist_ok=True)
    base = _safe_name(stem or dataset)
    path = raw_dir / f"{base}{suffix}"
    if path_exists(path):
        if path.read_bytes() != raw:
            raise HistoricalResponseError(
                f"immutable raw receipt changed for {dataset} {base}"
            )
        return path
    with tempfile.NamedTemporaryFile(dir=raw_dir, delete=False) as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
        tmp_path = Path(handle.name)
    try:
        try:
            os.link(tmp_path, path)
        except FileExistsError:
            if path.read_bytes() != raw:
                raise HistoricalResponseError(
                    f"immutable raw receipt changed for {dataset} {base}"
                )
    finally:
        tmp_path.unlink(missing_ok=True)
    return path


def _write_json(path: Path, payload: Any, *, preserve_if_equal: bool = False) -> None:
    body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if preserve_if_equal and path.is_file() and path.read_bytes() == body.encode():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(body, encoding="utf-8")
    os.replace(tmp, path)


def _write_csv_report(path: Path, rows: list[DownloadResult]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = (
        list(asdict(rows[0]).keys())
        if rows
        else list(DownloadResult("", "", 0, None).__dataclass_fields__)
    )
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(asdict(row))
    os.replace(tmp, path)


def _read_existing(path: Path) -> pl.DataFrame:
    if not source_exists(path):
        return pl.DataFrame()
    return read_frame(path)


def _read_existing_row_count(path: Path) -> int:
    if not source_exists(path):
        return 0
    from stockagent.data.partitioned_parquet import ParquetSource
    # The logical name can still be an older preserved baseline. Count the
    # accepted generation, not that file or a full decode of its replacement.
    with ParquetSource(path) as source:
        return source.rows


def _merge_frames(
    existing: pl.DataFrame, incoming: pl.DataFrame, *, refresh: bool
) -> pl.DataFrame:
    if refresh or existing.is_empty():
        return incoming
    if incoming.is_empty():
        return existing
    # A snapshot's subject date is not its publication/vintage key.  Preserve
    # every payload transition, including a correction that later reverts to
    # previously seen bytes.  Unchanged consecutive bytes are a semantic
    # no-op.  Older archives lacking the digest remain intact.
    if "_payload_sha256" in incoming.columns:
        if "_payload_sha256" in existing.columns:
            if "_downloaded_at_utc" in existing.columns:
                if "_resource" in incoming.columns and "_resource" in existing.columns:
                    latest = (
                        existing.select("_resource", "_payload_sha256", "_downloaded_at_utc")
                        .with_columns(pl.col("_resource").fill_null("").alias("_dedupe_resource"))
                        .sort("_downloaded_at_utc", maintain_order=True)
                        .unique(subset=["_dedupe_resource"], keep="last")
                        .select(
                            "_dedupe_resource",
                            pl.col("_payload_sha256").alias("_last_payload_sha256"),
                        )
                    )
                    incoming = (
                        incoming.with_columns(
                            pl.col("_resource").fill_null("").alias("_dedupe_resource")
                        )
                        .join(latest, on="_dedupe_resource", how="left", validate="m:1")
                        .filter(
                            pl.col("_last_payload_sha256").is_null()
                            | (pl.col("_payload_sha256") != pl.col("_last_payload_sha256"))
                        )
                        .drop("_dedupe_resource", "_last_payload_sha256")
                    )
                else:
                    latest_digest = (
                        existing.select("_payload_sha256", "_downloaded_at_utc")
                        .sort("_downloaded_at_utc", maintain_order=True)
                        .get_column("_payload_sha256")[-1]
                    )
                    if latest_digest is not None:
                        incoming = incoming.filter(pl.col("_payload_sha256") != latest_digest)
        if incoming.is_empty():
            return existing
        return pl.concat([existing, incoming], how="diagonal_relaxed")
    # Snapshot files are daily vintages. Re-running one day may replace that
    # day's parsed snapshot, but must never erase an older day's bytes merely
    # because the provider repeats the same report/data date.
    if "_as_of_date" in incoming.columns and "_as_of_date" in existing.columns:
        incoming_vintages = (
            incoming.select(pl.col("_as_of_date").unique()).to_series().to_list()
        )
        kept = existing.filter(~pl.col("_as_of_date").is_in(incoming_vintages))
        sort_columns = ["_as_of_date"]
        if DATE_COLUMN in incoming.columns and DATE_COLUMN in existing.columns:
            sort_columns.append(DATE_COLUMN)
        return pl.concat([kept, incoming], how="diagonal_relaxed").sort(sort_columns)
    key_columns = [
        column
        for column in (
            DATE_COLUMN,
            "_dataset",
            "_resource",
            "_table_index",
            "_row_index",
        )
        if column in incoming.columns
    ]
    if DATE_COLUMN in incoming.columns and DATE_COLUMN in existing.columns:
        incoming_dates = (
            incoming.select(pl.col(DATE_COLUMN).unique()).to_series().to_list()
        )
        kept = existing.filter(~pl.col(DATE_COLUMN).is_in(incoming_dates))
        return pl.concat([kept, incoming], how="diagonal_relaxed").sort(DATE_COLUMN)
    if key_columns and all(column in existing.columns for column in key_columns):
        incoming_keys = incoming.select(key_columns).unique()
        kept = existing.join(incoming_keys, on=key_columns, how="anti")
        return pl.concat([kept, incoming], how="diagonal_relaxed")
    return incoming


def _unchanged_historical_overlap(
    path: Path, frame: pl.DataFrame, *, refresh: bool
) -> bool:
    """Prove a no-op from the affected dates without decoding the full archive."""

    # Daily historical refreshes normally replace only one or two session
    # dates.  Prove an unchanged overlap against those dates before decoding
    # the complete multi-year parquet archive.  Do not use this shortcut for
    # snapshot vintages, append-only payload histories, full refreshes, or the
    # TWSE OHLCV malformed-date repair below.
    if (
        not frame.is_empty()
        and source_exists(path)
        and not refresh
        and source_name(path) != "twse_daily_ohlcv.parquet"
        and DATE_COLUMN in frame.columns
        and "_as_of_date" not in frame.columns
        and "_payload_sha256" not in frame.columns
    ):
        existing_schema = polars_schema(path)
        # Official table columns have changed over the archive lifetime. The
        # current day's frame can omit old columns that are already null for
        # that day; diagonal_relaxed merge would restore those null columns.
        # Any genuinely new column or changed common dtype must take the full
        # merge path instead of being interpreted as an unchanged overlap.
        if (
            set(frame.columns) <= set(existing_schema)
            and all(
                existing_schema[name] == dtype
                for name, dtype in frame.schema.items()
            )
        ):
            missing_columns = [
                name for name in existing_schema if name not in frame.columns
            ]
            comparable = frame.with_columns([
                pl.lit(None).cast(existing_schema[name]).alias(name)
                for name in missing_columns
            ])
            overlap_dates = frame.get_column(DATE_COLUMN).unique().to_list()
            stable_columns = [
                name for name in existing_schema if name != "_downloaded_at_utc"
            ]
            overlap = (
                collect_parquet(path, lambda scan: (scan
                .filter(pl.col(DATE_COLUMN).is_in(overlap_dates))
                .select(stable_columns)))
            )
            if overlap.equals(comparable.select(stable_columns), null_equal=True):
                # The full merge sorts by date.  Do not preserve a legacy
                # archive whose physical order or date validity still needs
                # that canonicalization.
                date_column = pl.col(DATE_COLUMN)
                order_check = collect_parquet(path, lambda scan: (scan.select(
                    date_column.is_null().any().alias("has_null_date"),
                    (date_column < date_column.shift(1)).any().alias("out_of_order"),
                ))).row(0, named=True)
                return not order_check["has_null_date"] and not order_check["out_of_order"]
    return False


def _partitioned_snapshot_delta(base, frame: pl.DataFrame) -> pl.DataFrame | None:
    """Same single-resource transition as _merge_frames, using only two historical columns.

    A repeated body is not a new observation. A -> B -> A *is*. Use the
    latest observation clock (last physical row for ties), not the last
    member, a subject date, or membership in all previously seen hashes.
    """
    digest, clock = "_payload_sha256", "_downloaded_at_utc"
    if (not base.manifest or not base.rows or not {digest, clock}.issubset(frame.columns)
            or "_resource" in frame.columns):
        return None
    schema = pl.Schema(base.schema)
    if (not {digest, clock}.issubset(schema) or "_resource" in schema
            or any(schema.get(key) != dtype for key, dtype in frame.schema.items())):
        return None  # Evolving schemas and distribution sets keep the original merge.
    latest = (base.scan().select(pl.col(digest).filter(
        pl.col(clock).eq_missing(pl.col(clock).max())).last()).collect().item())
    return frame if latest is None else frame.filter(pl.col(digest) != latest)


def _append_snapshot_transition(path: Path, frame: pl.DataFrame, *, reserve_as_written: bool) -> int | None:
    if not source_exists(path) or "_resource" in frame.columns:
        return None
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data.working_parquet import append_working_parquet

    base = ParquetSource(path)
    delta = _partitioned_snapshot_delta(base, frame)
    if delta is None:
        return None
    if delta.is_empty():
        base.verify()
        return base.rows
    schema = pl.Schema(base.schema)
    delta = delta.select([pl.col(key) if key in delta.columns else pl.lit(None, dtype=dtype).alias(key)
                          for key, dtype in schema.items()])
    arrow = delta.to_arrow()
    if not base.schema.remove_metadata().equals(arrow.schema.remove_metadata()):
        return None
    root = next((p for p in path.absolute().parents if p.name.startswith("data_")), path.parent)
    append_working_parquet(path, arrow, source_identity={
        "contract": "provider_native_working_table_v1", "root": root.name, "logical_name": path.name,
    }, before_commit=base.verify, reserve_as_written=reserve_as_written)
    return base.rows + delta.height


def _write_parquet_merged(path: Path, frame: pl.DataFrame, *, refresh: bool,
                          reserve_as_written: bool = False) -> int:
    if frame.is_empty():
        return _read_existing_row_count(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not refresh and "_payload_sha256" in frame.columns:
        appended = _append_snapshot_transition(path, frame, reserve_as_written=reserve_as_written)
        if appended is not None:
            return appended
    if _unchanged_historical_overlap(path, frame, refresh=refresh):
        return _read_existing_row_count(path)
    from stockagent.data.partitioned_parquet import ParquetSource
    previous_source = ParquetSource(path) if source_exists(path) else None
    existing = _read_existing(path)
    repaired_malformed_dates = False
    if (source_name(path) == "twse_daily_ohlcv.parquet" and not existing.is_empty()
            and {DATE_COLUMN, "_url", "證券代號"} <= set(existing.columns)
            and {DATE_COLUMN, "證券代號"} <= set(frame.columns)):
        # Remove a malformed-date copy only after the requested official day
        # has produced a replacement for that exact security. No date is
        # inferred from a typo, and unmatched old evidence stays visible.
        replacements = set(frame.select(DATE_COLUMN, "證券代號").iter_rows())
        rejected_indices: list[int] = []
        malformed = existing.with_row_index("_repair_row_index").filter(
            pl.col(DATE_COLUMN).str.strptime(pl.Date, "%Y-%m-%d", strict=False).is_null()
        )
        for row in malformed.select("_repair_row_index", "_url", "證券代號").iter_rows(named=True):
            parsed = urlparse(str(row["_url"] or ""))
            query = dict(parse_qsl(parsed.query))
            token = query.get("date", "")
            if (parsed.scheme == "https" and parsed.netloc in {"www.twse.com.tw", "wwwc.twse.com.tw"}
                    and parsed.path == "/rwd/zh/afterTrading/MI_INDEX"
                    and query.get("type") == "ALLBUT0999"
                    and re.fullmatch(r"\d{8}", token)):
                official_date = datetime.strptime(token, "%Y%m%d").date().isoformat()
                if (official_date, row["證券代號"]) in replacements:
                    rejected_indices.append(int(row["_repair_row_index"]))
        if rejected_indices:
            existing = existing.with_row_index("_repair_row_index").filter(
                ~pl.col("_repair_row_index").is_in(rejected_indices)
            ).drop("_repair_row_index")
            repaired_malformed_dates = True
    merged = _merge_frames(existing, frame, refresh=refresh)
    # Re-fetching an overlap updates the observation timestamp even when the
    # official payload is byte-for-byte equivalent.  Rewriting a multi-million
    # row archive for that volatile field invalidates every derived cache and
    # used to trigger another 5-8 minute close rebuild on each boundary retry.
    # Preserve the prior receipt rows only when every non-volatile value and
    # row order is identical; any actual value/provenance/schema change still
    # publishes atomically below.
    stable_columns = [
        name for name in merged.columns if name != "_downloaded_at_utc"
    ]
    if (
        not refresh
        and not repaired_malformed_dates
        and not existing.is_empty()
        and existing.columns == merged.columns
        and existing.height == merged.height
        and existing.select(stable_columns).equals(
            merged.select(stable_columns),
            null_equal=True,
        )
    ):
        return int(existing.height)
    def unchanged():
        if previous_source is not None:
            previous_source.verify()
        elif source_exists(path):
            raise ValueError('another public collector published this source during merge')
    if reserve_as_written:
        from stockagent.data.working_parquet import store_stream

        # The C/WSL backing reserve protects encoded bytes and manifest staging,
        # not the Arrow memory of the historical table. Keep the existing
        # hard ceiling, complete merge and lineage, and reserve each write
        # before it occurs, holding the lease through reference publication.
        table = merged.to_arrow()
        store_stream(
            path, table.to_batches(max_chunksize=65536), table.schema,
            rows=table.num_rows, maximum_growth_bytes=3*table.nbytes+64*1024**2,
            source_identity={"contract": "provider_native_working_table_v1",
                             "root": path.parent.name, "logical_name": path.name},
            partition_rows=65536, before_commit=unchanged, reserve_as_written=True,
        )
    else:
        write_working_parquet(path, merged, compression='snappy',before_commit=unchanged)
    return int(merged.height)


def _copy_file_atomic(source: Path, destination: Path) -> None:
    write_working_parquet(destination, read_frame(source))


def _bootstrap_historical_partial_from_raw(
    spec: DatasetSpec,
    output_dir: Path,
    cache: HistoricalResumeCache,
    allowed_dates: set[date],
) -> None:
    raw_dir = output_dir / "raw" / spec.name
    try:
        existing_counts, _ = _existing_date_counts(cache.partial_path)
    except Exception:
        existing_counts = {}
    existing_dates = set(existing_counts)
    pending_frames: list[pl.DataFrame] = []
    pending_results: list[tuple[HistoricalDateResult, str]] = []

    def flush() -> None:
        nonlocal pending_frames, pending_results
        if not pending_frames:
            return
        incoming = pl.concat(pending_frames, how="diagonal_relaxed")
        if DATE_COLUMN in incoming.columns:
            incoming = incoming.sort(DATE_COLUMN)
        _write_parquet_merged(cache.partial_path, incoming, refresh=False)
        for cached_result, source in pending_results:
            _append_historical_journal_record(
                cache,
                spec,
                cached_result,
                status="data",
                source=source,
            )
        pending_frames = []
        pending_results = []

    if raw_dir.is_dir():
        for raw_path in sorted(raw_dir.iterdir()):
            if raw_path.suffix.lower() not in {".json", ".html"}:
                continue
            try:
                day = _parse_date(raw_path.stem[:10])
            except ValueError:
                continue
            if day not in allowed_dates or day in existing_dates:
                continue
            url, response_kind = _historical_request_info(spec, day)
            try:
                frame, _ = _parse_historical_response_content(
                    spec,
                    day,
                    raw_path.read_bytes(),
                    response_kind,
                )
            except Exception:
                # A corrupt or parser-incompatible receipt is not trusted. The date
                # remains unresolved and will be fetched again from the official source.
                continue
            if frame.is_empty():
                continue
            fetched_at = datetime.fromtimestamp(
                raw_path.stat().st_mtime,
                tz=timezone.utc,
            ).isoformat()
            staged = _append_common_columns(
                frame,
                spec,
                fetched_at=fetched_at,
                url=url,
            )
            result = HistoricalDateResult(
                day=day,
                url=url,
                frame=frame,
                raw_path=str(raw_path),
            )
            pending_frames.append(staged)
            pending_results.append((result, "raw_bootstrap"))
            existing_dates.add(day)
            if len(pending_frames) >= 250:
                flush()
    flush()

    # A parser-contract bump can make a previously rejected HTTP-200 receipt
    # safe to parse. Reuse it only after its append-only journal event, official
    # URL, content-addressed filename, byte length, and full hashes all agree.
    for day, payload, raw_path in _validated_historical_failed_receipts(
        output_dir,
        spec,
        allowed_dates,
    ):
        if day in existing_dates:
            continue
        try:
            content = raw_path.read_bytes()
        except OSError:
            continue
        digest = hashlib.sha256(content).hexdigest()
        if (
            payload.get("raw_sha256") != digest
            or payload.get("body_sha256") != digest
            or int(payload.get("raw_size", -1)) != len(content)
            or int(payload.get("content_length", -1)) != len(content)
        ):
            continue
        url, response_kind = _historical_request_info(spec, day)
        receipt_url = str(payload.get("url") or url)
        try:
            frame, _ = _parse_historical_response_content(
                spec,
                day,
                content,
                response_kind,
            )
            fetched_at = str(payload["recorded_at_utc"])
            datetime.fromisoformat(fetched_at.replace("Z", "+00:00"))
            response_attempts = int(payload.get("response_attempts", 0))
        except Exception:
            # The receipt remains a failure under this parser contract and its
            # date stays in the network request plan.
            continue
        if frame.is_empty():
            continue
        staged = _append_common_columns(
            frame,
            spec,
            fetched_at=fetched_at,
            url=receipt_url,
        )
        result = HistoricalDateResult(
            day=day,
            url=receipt_url,
            frame=frame,
            raw_path=str(raw_path),
            http_status=200,
            content_type=payload.get("content_type"),
            content_length=len(content),
            body_sha256=digest,
            body_snippet=payload.get("body_snippet"),
            response_attempts=response_attempts,
        )
        pending_frames.append(staged)
        pending_results.append((result, "raw_failure_reparse"))
        existing_dates.add(day)
        if len(pending_frames) >= 250:
            flush()
    flush()


def _prepare_historical_resume_cache(
    spec: DatasetSpec,
    args: argparse.Namespace,
    output_dir: Path,
    plan: HistoricalDownloadPlan,
) -> HistoricalResumeCache:
    cache_key = _historical_resume_cache_key(spec)
    resume_enabled = bool(getattr(args, "resume", True))
    if not resume_enabled:
        cache_key = f"{cache_key}-fresh-{os.getpid()}-{time.time_ns()}"
    cache = HistoricalResumeCache(
        cache_key=cache_key,
        journal_path=_historical_journal_path(output_dir, spec),
        partial_path=_historical_partial_path(output_dir, spec, cache_key),
        data_dates=set(),
        empty_dates=set(),
    )
    plan.state.update(
        {
            "resume_enabled": resume_enabled,
            "resume_cache_key": cache.cache_key,
            "journal_path": str(cache.journal_path.relative_to(output_dir)),
            "partial_path": str(cache.partial_path.relative_to(output_dir)),
        }
    )
    if not plan.replace_output:
        if args.max_dates is not None:
            plan.dates = plan.dates[: max(0, int(args.max_dates))]
        return cache

    if not resume_enabled:
        if args.max_dates is not None:
            plan.dates = plan.dates[: max(0, int(args.max_dates))]
        return cache

    _bootstrap_historical_partial_from_raw(
        spec,
        output_dir,
        cache,
        plan.all_weekdays,
    )
    try:
        partial_counts, _ = _existing_date_counts(cache.partial_path)
    except Exception:
        partial_counts = {}
    if _requires_strict_session_calendar(spec, args):
        partial_in_range = {
            day for day in partial_counts if plan.start <= day <= plan.end
        }
        calendar_disagreement = partial_in_range - plan.all_weekdays
        if calendar_disagreement:
            examples = ", ".join(
                day.isoformat() for day in sorted(calendar_disagreement)[:5]
            )
            raise RuntimeError(
                f"{spec.name} staged partial dates disagree with its verified "
                f"session calendar: count={len(calendar_disagreement)} "
                f"examples={examples}"
            )
    latest = _load_historical_journal_latest(
        cache.journal_path,
        spec,
        cache.cache_key,
    )
    latest_failed = {
        day for day, payload in latest.items() if payload.get("status") == "failed"
    }
    cached_data = (set(partial_counts) & plan.all_weekdays) - latest_failed
    cached_empty = {
        day
        for day, payload in latest.items()
        if payload.get("status") == "empty" and day in plan.all_weekdays
    }
    if _requires_strict_session_calendar(spec, args):
        cached_empty &= _validated_source_unavailable_receipt_dates(
            output_dir,
            spec,
            plan.all_weekdays,
        )
    cached_empty.difference_update(cached_data)

    try:
        suspicious_cached, _ = _suspicious_ohlcv_dates(
            cache.partial_path,
            spec,
            partial_counts,
        )
    except Exception:
        suspicious_cached = set(partial_counts)
    suspicious_cached &= plan.all_weekdays
    plan.suspicious_dates |= suspicious_cached
    cached_data.difference_update(suspicious_cached)

    cache.data_dates = cached_data
    cache.empty_dates = cached_empty
    plan.state["resumed_data_dates"] = len(cached_data)
    plan.state["resumed_empty_dates"] = len(cached_empty)
    resolved = cached_data | cached_empty
    plan.dates = [
        day for day in plan.dates if day not in resolved or day in suspicious_cached
    ]
    if args.max_dates is not None:
        plan.dates = plan.dates[: max(0, int(args.max_dates))]
    return cache


def _validate_historical_partial_for_publish(
    spec: DatasetSpec,
    partial_path: Path,
    all_weekdays: set[date],
    confirmed_empty_dates: set[date],
) -> None:
    counts, invalid_date_values = _existing_date_counts(partial_path)
    partial_dates = set(counts)
    expected_data_dates = all_weekdays - confirmed_empty_dates
    missing = expected_data_dates - partial_dates
    unexpected = partial_dates - all_weekdays
    issues: list[str] = []
    if invalid_date_values:
        issues.append(f"invalid_date_values={len(invalid_date_values)}")
    if missing:
        issues.append(f"missing_data_dates={len(missing)}")
    if unexpected:
        issues.append(f"unexpected_dates={len(unexpected)}")
    suspicious, suspicious_issues = _suspicious_ohlcv_dates(
        partial_path,
        spec,
        counts,
    )
    suspicious &= all_weekdays
    if suspicious:
        issues.append(f"suspicious_dates={len(suspicious)}")
    issues.extend(suspicious_issues)
    if issues:
        raise RuntimeError(
            f"staged historical partial failed publish validation for {spec.name}: "
            + "; ".join(issues)
        )


def _latest_existing_date(path: Path) -> date | None:
    if not source_exists(path):
        return None
    try:
        metadata = pq.read_metadata(path)
        schema = metadata.schema.to_arrow_schema()
        date_idx = schema.get_field_index(DATE_COLUMN)
        if date_idx >= 0:
            latest: date | None = None
            for row_group_idx in range(metadata.num_row_groups):
                stats = metadata.row_group(row_group_idx).column(date_idx).statistics
                if stats is None or not bool(getattr(stats, "has_min_max", False)):
                    continue
                value = stats.max
                if isinstance(value, datetime):
                    parsed = value.date()
                elif isinstance(value, date):
                    parsed = value
                else:
                    if isinstance(value, bytes):
                        value = value.decode("utf-8", errors="ignore")
                    parsed = _parse_date(str(value)[:10])
                latest = parsed if latest is None else max(latest, parsed)
            if latest is not None:
                return latest
    except Exception:
        pass
    try:
        frame = collect_parquet(path, lambda scan: (scan.select(pl.col(DATE_COLUMN).max())))
    except Exception:
        return None
    if frame.is_empty():
        return None
    value = frame.item()
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value)[:10]
    try:
        return _parse_date(text)
    except ValueError:
        return None


def _finish_historical_coverage_state(
    spec: DatasetSpec,
    args: argparse.Namespace,
    output_dir: Path,
    plan: HistoricalDownloadPlan,
    *,
    data_dates: set[date],
    empty_dates: set[date],
    errors: dict[date, str],
    replacement_promoted: bool,
) -> tuple[bool, int]:
    mode = _canonical_mode(args.mode)
    if plan.replace_output:
        # For a failed rebuild, report the durable staged coverage rather than
        # pretending every successful date was lost. Production remains untouched
        # until replacement_promoted is true.
        existing_after = set(data_dates)
        confirmed_empty = set(empty_dates)
    else:
        existing_after = set(plan.existing_dates) | set(data_dates)
        confirmed_empty = set(plan.confirmed_empty_dates)
        confirmed_empty.update(empty_dates)
    confirmed_empty.difference_update(existing_after)
    confirmed_empty.difference_update(errors)
    confirmed_source_unavailable = {
        day
        for day in confirmed_empty
        if _known_source_unavailable_reason(spec, day) is not None
    }
    last_source_unavailable = {
        day
        for day in empty_dates
        if _known_source_unavailable_reason(spec, day) is not None
    }

    missing_after = plan.all_weekdays - existing_after - confirmed_empty
    state = dict(plan.state)
    stored_failed_dates = state.get("failed_dates", {})
    if not isinstance(stored_failed_dates, dict):
        stored_failed_dates = {}
    failed_dates: dict[str, Any] = {}
    pruned_failed_date_keys: list[str] = []
    for raw_day, message in stored_failed_dates.items():
        raw_key = str(raw_day)
        try:
            day = _parse_date(raw_key[:10])
        except ValueError:
            pruned_failed_date_keys.append(raw_key)
            continue
        if day not in plan.all_weekdays:
            pruned_failed_date_keys.append(raw_key)
            continue
        failed_dates[day.isoformat()] = message
    for day in data_dates | empty_dates:
        failed_dates.pop(day.isoformat(), None)
    for day, message in errors.items():
        if day not in plan.all_weekdays:
            pruned_failed_date_keys.append(day.isoformat())
            continue
        failed_dates[day.isoformat()] = message
    unresolved_failed = (
        _state_failed_date_set({"failed_dates": failed_dates}) & plan.all_weekdays
    )
    unresolved_after = missing_after | unresolved_failed
    resume_coverage_complete = not unresolved_after
    full_coverage = resume_coverage_complete and (
        not plan.replace_output or replacement_promoted
    )
    publication_pending = (
        plan.replace_output and not replacement_promoted and not unresolved_after
    )
    previous_baseline = bool(state.get("baseline_established"))
    baseline_established = previous_baseline or (
        mode in {"rebuild", "repair"} and full_coverage
    )
    try:
        prior_pruned_failed_dates = max(
            0, int(state.get("pruned_failed_dates_total", 0))
        )
    except (TypeError, ValueError):
        prior_pruned_failed_dates = 0
    pruned_failed_date_keys = sorted(set(pruned_failed_date_keys))
    state.update(
        {
            "schema_version": COVERAGE_STATE_SCHEMA_VERSION,
            "dataset": spec.name,
            "updated_at_utc": _now_utc(),
            "last_mode": mode,
            "coverage_start": plan.start.isoformat(),
            "coverage_end": plan.end.isoformat(),
            "baseline_established": baseline_established,
            "coverage_complete": full_coverage,
            "resume_coverage_complete": resume_coverage_complete,
            "replacement_promoted": replacement_promoted,
            "confirmed_empty_dates": sorted(day.isoformat() for day in confirmed_empty),
            "confirmed_source_unavailable_dates": sorted(
                day.isoformat() for day in confirmed_source_unavailable
            ),
            "confirmed_empty_date_accounting": {
                "total": len(confirmed_empty),
                "source_unavailable": len(confirmed_source_unavailable),
                "other_confirmed_no_data": len(
                    confirmed_empty - confirmed_source_unavailable
                ),
            },
            "source_unavailable_ranges": (
                _known_source_unavailable_range_summaries(
                    spec,
                    plan.start,
                    plan.end,
                    confirmed_dates=confirmed_source_unavailable,
                    expected_dates=plan.all_weekdays,
                )
            ),
            "failed_dates": dict(sorted(failed_dates.items())),
            "last_pruned_failed_dates": len(pruned_failed_date_keys),
            "last_pruned_failed_date_examples": pruned_failed_date_keys[:10],
            "pruned_failed_dates_total": (
                prior_pruned_failed_dates + len(pruned_failed_date_keys)
            ),
            "last_requested_dates": len(plan.dates),
            "last_fetched_dates": len(data_dates),
            "last_empty_dates": len(empty_dates),
            "last_source_unavailable_dates": len(last_source_unavailable),
            "last_failed_dates": len(errors),
            "missing_dates_after": len(unresolved_after) + int(publication_pending),
            "staged_dates": len(existing_after),
            "publication_pending": publication_pending,
        }
    )
    if full_coverage:
        state["checked_through"] = plan.end.isoformat()
    _write_json(_coverage_state_path(output_dir, spec), state)
    return full_coverage, len(unresolved_after) + int(publication_pending)


def _historical_request_info(spec: DatasetSpec, day: date) -> tuple[str, str]:
    assert spec.url_template is not None
    if (
        spec.name == TPEX_OFFICIAL_CALENDAR_DATASET
        or spec.name in TPEX_SESSION_DEPENDENT_DATASETS
    ):
        return _tpex_historical_request(day, spec)
    return (
        spec.url_template.format(date=_format_date(day, spec.date_format)),
        "json",
    )


def _historical_request_sources(
    spec: DatasetSpec,
    day: date,
    args: argparse.Namespace,
) -> list[tuple[str, str]]:
    """Return ordered official sources for one historical/session request.

    The dated TWSE web report is the canonical historical archive, but it can
    remain empty before the cash-market open even after the official current-
    session OpenAPI has published the complete TWTB4U master. Use OpenAPI only
    for the explicitly requested same-session rule date; its row-level ROC date
    is validated before any data can be promoted.
    """

    primary_url, response_kind = _historical_request_info(spec, day)
    sources: list[tuple[str, str]] = []
    same_session_text = str(getattr(args, "same_session_rule_date", None) or "").strip()
    if spec.name == "twse_day_trade_eligibility" and same_session_text:
        try:
            same_session_day = _parse_date(same_session_text)
        except ValueError:
            same_session_day = None
        if day == same_session_day:
            sources.append((TWSE_DAY_TRADE_OPENAPI_URL, "twse_day_trade_openapi_json"))
    sources.append((primary_url, response_kind))
    fallback_url = _historical_response_fallback_url(spec, primary_url)
    if fallback_url is not None:
        sources.append((fallback_url, response_kind))
    return sources


def _historical_response_fallback_url(
    spec: DatasetSpec, primary_url: str
) -> str | None:
    replacements = {
        "twse_daily_ohlcv": (
            "/rwd/zh/afterTrading/MI_INDEX",
            "/exchangeReport/MI_INDEX",
        ),
        "twse_market_index": (
            "/rwd/zh/afterTrading/MI_INDEX",
            "/exchangeReport/MI_INDEX",
        ),
        "twse_daily_valuation": (
            "/rwd/zh/afterTrading/BWIBBU_d",
            "/exchangeReport/BWIBBU_d",
        ),
        "twse_institutional_trades": (
            "/rwd/zh/fund/T86",
            "/fund/T86",
        ),
        "twse_margin_balance": (
            "/rwd/zh/marginTrading/MI_MARGN",
            "/exchangeReport/MI_MARGN",
        ),
    }
    replacement = replacements.get(spec.name)
    if replacement is None:
        return None
    fallback_url = primary_url.replace(*replacement, 1)
    return fallback_url if fallback_url != primary_url else None


def _twse_official_host_fallback_url(url: str) -> str | None:
    """Return the same official TWSE route on its alternate public host."""

    fallback = url.replace(
        "https://wwwc.twse.com.tw/",
        "https://www.twse.com.tw/",
        1,
    )
    return fallback if fallback != url else None


def _historical_cache_busted_url(url: str) -> str:
    separator = "&" if "?" in url else "?"
    return f"{url}{separator}_={time.time_ns()}"


def _parse_twse_day_trade_openapi_payload(
    payload: Any,
    request_date: date,
) -> pl.DataFrame:
    if not isinstance(payload, list) or not payload:
        raise HistoricalResponseError(
            "official TWSE day-trade OpenAPI returned no rows"
        )

    required_fields = {"Date", "Code", "Name", "Suspension"}
    records: list[dict[str, Any]] = []
    declared_dates: set[date] = set()
    for row_index, row in enumerate(payload):
        if not isinstance(row, dict):
            raise HistoricalResponseError(
                "official TWSE day-trade OpenAPI contains a non-object row: "
                f"row={row_index}"
            )
        missing = sorted(required_fields - set(row))
        if missing:
            raise HistoricalResponseError(
                "official TWSE day-trade OpenAPI row missing required fields: "
                f"row={row_index} fields={','.join(missing)}"
            )
        raw_date = str(row["Date"] or "").strip()
        try:
            if re.fullmatch(r"\d{7}", raw_date):
                declared = date(
                    int(raw_date[:3]) + 1911,
                    int(raw_date[3:5]),
                    int(raw_date[5:7]),
                )
            elif re.fullmatch(r"\d{8}", raw_date):
                declared = datetime.strptime(raw_date, "%Y%m%d").date()
            else:
                raise ValueError("unsupported compact date")
        except ValueError as exc:
            raise HistoricalResponseError(
                "official TWSE day-trade OpenAPI contains an invalid Date: "
                f"row={row_index} value={raw_date!r}"
            ) from exc
        declared_dates.add(declared)
        if row["Suspension"] is None:
            raise HistoricalResponseError(
                "official TWSE day-trade OpenAPI contains a null suspension "
                f"marker: row={row_index}"
            )
        records.append(
            {
                DATE_COLUMN: declared.isoformat(),
                "證券代號": row["Code"],
                "證券名稱": row["Name"],
                "暫停現股賣出後現款買進當沖註記": row["Suspension"],
                "_row_index": row_index,
            }
        )

    _validate_historical_response_date(
        DEFAULT_DATASETS["twse_day_trade_eligibility"],
        request_date,
        declared_dates,
    )
    return _frame_from_records(records)


def _parse_historical_response_content(
    spec: DatasetSpec,
    day: date,
    content: bytes,
    response_kind: str,
) -> tuple[pl.DataFrame, str]:
    if not content:
        raise HistoricalResponseError("official response body is empty")
    if response_kind in TPEX_LEGACY_HTML_RESPONSE_KINDS:
        decoded = _decode_tpex_archive_html(content)
        if response_kind == "tpex_margin_archive_html":
            frame = _parse_tpex_margin_archive_html(decoded, day, spec)
        elif response_kind == "tpex_institutional_archive_html":
            frame = _parse_tpex_institutional_archive_html(decoded, day, spec)
        else:
            frame = _parse_tpex_valuation_archive_html(decoded, day, spec)
        frame = _normalize_historical_frame(spec, frame)
        if frame.is_empty():
            raise HistoricalResponseError(
                "official TPEx archive produced no rows on a validated open session"
            )
        _validate_historical_frame(spec, day, frame)
        return frame, ".html"
    if response_kind == "archive_html":
        decoded, lossy_name_receipt = _decode_tpex_daily_archive_html(content)
        declared_dates = _declared_dates_from_text(
            decoded
        ) | _tpex_archive_declared_dates(
            decoded,
            response_kind,
        )
        if not declared_dates:
            raise HistoricalResponseError(
                f"official TPEx archive declares no date for {spec.name}"
            )
        _validate_historical_response_date(
            spec,
            day,
            declared_dates,
        )
        frame = _parse_tpex_daily_quotes_html(
            decoded,
            day,
            lossy_name_receipt=lossy_name_receipt,
        )
        if frame.is_empty() and not _text_explicitly_reports_no_data(decoded):
            raise HistoricalResponseError(
                "official HTML response did not explicitly report no data but parser produced no rows"
            )
        frame = _validate_tpex_daily_numeric_cells(
            frame,
            lossy_name_receipt=lossy_name_receipt,
        )
        return frame, ".html"

    decoded, _ = _decode_bytes(content)
    try:
        payload = json.loads(decoded)
    except (json.JSONDecodeError, TypeError) as exc:
        raise HistoricalResponseError(
            f"official response is not valid JSON: {exc}"
        ) from exc
    if response_kind == "twse_day_trade_openapi_json":
        frame = _parse_twse_day_trade_openapi_payload(payload, day)
        frame = _normalize_historical_frame(spec, frame)
        _validate_historical_frame(spec, day, frame)
        return frame, ".json"
    _validate_json_historical_response_date(payload, spec, day)
    explicit_no_data = _json_payload_explicitly_reports_no_data(
        payload
    ) or _json_payload_has_structured_empty_table(payload, spec)
    status_error = _json_payload_status_error(payload)
    if status_error is not None:
        raise HistoricalResponseError(
            f"official response status is not OK: {status_error}"
        )
    if response_kind == "legacy_json_html":
        raw_html = str(payload.get("html", ""))
        frame = _parse_tpex_daily_quotes_html(raw_html, day)
        frame = _validate_tpex_daily_numeric_cells(frame)
        explicit_no_data = explicit_no_data or _text_explicitly_reports_no_data(
            raw_html
        )
    else:
        frame = _parse_json_table_payload(payload, spec, day)
    frame = _normalize_historical_frame(spec, frame)
    if frame.is_empty() and not explicit_no_data:
        raise HistoricalResponseError(
            "official JSON response did not explicitly report no data but parser produced no rows"
        )
    if frame.is_empty() and spec.name in DAY_TRADE_ELIGIBILITY_DATASETS:
        # Both exchanges have a nonempty eligible universe on every validated
        # cash-equity session from the 2014-01-06 regime start.  Accepting an
        # empty table here would turn a stale/error response into a false
        # complete receipt and later make the strategy silently untradeable.
        raise HistoricalResponseError(
            "official day-trade eligibility report returned no rows on a "
            "validated open session"
        )
    if (
        frame.is_empty()
        and spec.name in TPEX_SESSION_DEPENDENT_DATASETS
        and _known_source_unavailable_reason(spec, day) is None
    ):
        raise HistoricalResponseError(
            "official TPEx report returned no rows on a validated open session"
        )
    _validate_historical_frame(spec, day, frame)
    return frame, ".json"


def _historical_response_audit(
    response: requests.Response,
    *,
    response_attempts: int,
) -> dict[str, Any]:
    content = response.content
    content_type = str(
        response.headers.get("Content-Type", response.headers.get("content-type", ""))
    ).strip()
    decoded, _ = _decode_bytes(content[:1024])
    snippet = re.sub(r"\s+", " ", decoded).strip()[:256] or None
    return {
        "http_status": int(response.status_code),
        "content_type": content_type or None,
        "content_length": len(content),
        "body_sha256": hashlib.sha256(content).hexdigest(),
        "body_snippet": snippet,
        "response_attempts": int(response_attempts),
    }


def _historical_failure_raw_suffix(
    response: requests.Response,
    response_kind: str,
) -> str:
    content_type = str(
        response.headers.get("Content-Type", response.headers.get("content-type", ""))
    ).lower()
    content_start = response.content.lstrip()[:32].lower()
    if (
        response_kind == "archive_html"
        or response_kind in TPEX_LEGACY_HTML_RESPONSE_KINDS
        or "html" in content_type
        or content_start.startswith(b"<")
    ):
        return ".html"
    if "json" in content_type or response_kind in {"json", "legacy_json_html"}:
        return ".json"
    return ".bin"


def _download_historical_date(
    spec: DatasetSpec,
    day: date,
    args: argparse.Namespace,
    output_dir: Path,
) -> HistoricalDateResult:
    request_sources = _historical_request_sources(spec, day, args)
    primary_url, _primary_response_kind = request_sources[0]
    last_url = primary_url
    total_response_attempts = 0
    primary_returned_structured_empty = False
    try:
        response_retry_count = max(0, int(args.retries))
        for request_url_index, (base_url, response_kind) in enumerate(request_sources):
            for response_attempt in range(response_retry_count + 1):
                url = (
                    base_url
                    if response_attempt == 0
                    else _historical_cache_busted_url(base_url)
                )
                last_url = url
                try:
                    response = _http_get(
                        url,
                        timeout=args.timeout,
                        verify_ssl=bool(args.verify_ssl),
                        retries=int(args.retries),
                        retry_backoff=float(args.retry_backoff),
                        retry_security_blocks=(
                            request_url_index == len(request_sources) - 1
                        ),
                    )
                except requests.RequestException as primary_exc:
                    host_fallback_url = _twse_official_host_fallback_url(url)
                    if host_fallback_url is None:
                        raise
                    total_response_attempts += max(
                        0,
                        int(
                            getattr(
                                primary_exc,
                                "_stockagent_response_attempts",
                                0,
                            )
                        ),
                    )
                    _discard_http_session()
                    url = host_fallback_url
                    last_url = host_fallback_url
                    try:
                        response = _http_get(
                            host_fallback_url,
                            timeout=args.timeout,
                            verify_ssl=bool(args.verify_ssl),
                            retries=int(args.retries),
                            retry_backoff=float(args.retry_backoff),
                            retry_security_blocks=(
                                request_url_index == len(request_sources) - 1
                            ),
                        )
                    except requests.RequestException as fallback_exc:
                        if request_url_index < len(request_sources) - 1:
                            total_response_attempts += max(
                                0,
                                int(
                                    getattr(
                                        fallback_exc,
                                        "_stockagent_response_attempts",
                                        0,
                                    )
                                ),
                            )
                            _discard_http_session()
                            break
                        raise
                total_response_attempts += max(
                    1,
                    int(getattr(response, "_stockagent_response_attempts", 1)),
                )
                audit = _historical_response_audit(
                    response,
                    response_attempts=total_response_attempts,
                )
                try:
                    frame, raw_suffix = _parse_historical_response_content(
                        spec,
                        day,
                        response.content,
                        response_kind,
                    )
                except HistoricalResponseError as exc:
                    # A persistent connection can remain pinned to a poisoned
                    # historical cache/backend.  Do not let one unsafe HTTP
                    # 200 contaminate every later date handled by this worker.
                    _discard_http_session()
                    try_fallback_url = request_url_index < len(request_sources) - 1
                    retry_same_url = (
                        not try_fallback_url and response_attempt < response_retry_count
                    )
                    if retry_same_url or try_fallback_url:
                        # HTTP status/backoff policy belongs to _http_get.  A
                        # syntactically successful HTTP 200 can still be a
                        # cache-poisoned, wrong-date, or lossy receipt; retry it
                        # without deferring the provider-wide schedule.  The
                        # next _http_get still calls the host-global limiter's
                        # wait(), so semantic retries cannot exceed the
                        # configured request rate.  WAF/429/transport cooldowns
                        # remain provider-global inside _http_get.
                        if retry_same_url:
                            continue
                        break
                    raw_path: Path | None = None
                    if not args.skip_raw:
                        raw_path = _write_immutable_raw(
                            response.content,
                            output_dir / "raw_failures" / spec.name,
                            spec.name,
                            _historical_failure_raw_suffix(response, response_kind),
                            stem=(
                                f"{day.isoformat()}.{str(audit['body_sha256'])[:16]}"
                            ),
                        )
                    return HistoricalDateResult(
                        day=day,
                        url=url,
                        frame=pl.DataFrame(),
                        raw_path=str(raw_path) if raw_path else None,
                        error=str(exc),
                        **audit,
                    )

                # The newer TWSE rwd/IND route has at least one known historical
                # semantic anomaly (2009-02-02). Treat an otherwise valid empty
                # response conservatively too: confirm it through TWSE's official
                # exchangeReport/IND route before recording a weekday as empty.
                if frame.is_empty() and request_url_index < len(request_sources) - 1:
                    primary_returned_structured_empty = True
                    break

                final_fallback_empty = (
                    frame.is_empty()
                    and len(request_sources) > 1
                    and request_url_index == len(request_sources) - 1
                )
                strict_open_session = _requires_strict_session_calendar(spec, args)
                retry_cross_checked_empty = final_fallback_empty and (
                    primary_returned_structured_empty or strict_open_session
                )
                if (
                    retry_cross_checked_empty
                    and response_attempt < response_retry_count
                ):
                    delay = _retry_delay_seconds(
                        response,
                        response_attempt,
                        float(args.retry_backoff),
                    )
                    _global_tw_public_rate_limiter().defer(delay)
                    time.sleep(delay)
                    continue
                if final_fallback_empty and strict_open_session:
                    raw_path: Path | None = None
                    if not args.skip_raw:
                        raw_path = _write_immutable_raw(
                            response.content,
                            output_dir / "raw_failures" / spec.name,
                            spec.name,
                            _historical_failure_raw_suffix(response, response_kind),
                            stem=(
                                f"{day.isoformat()}.{str(audit['body_sha256'])[:16]}"
                            ),
                        )
                    return HistoricalDateResult(
                        day=day,
                        url=url,
                        frame=pl.DataFrame(),
                        raw_path=str(raw_path) if raw_path else None,
                        error=(
                            f"official {spec.name} returned no rows on a "
                            "verified open session"
                        ),
                        **audit,
                    )

                raw_path = None
                source_unavailable_reason = (
                    _known_source_unavailable_reason(spec, day)
                    if frame.is_empty()
                    else None
                )
                if source_unavailable_reason is not None:
                    # Coverage for a known official archive gap is valid only
                    # with one immutable, content-addressed journal receipt per
                    # requested open session. This intentionally overrides
                    # --skip-raw for the narrowly declared source gap.
                    raw_path = _write_immutable_raw(
                        response.content,
                        output_dir / "raw_empty" / spec.name,
                        spec.name,
                        raw_suffix,
                        stem=day.isoformat(),
                    )
                elif not args.skip_raw and not frame.is_empty():
                    raw_path = _write_raw(
                        response.content,
                        output_dir / "raw" / spec.name,
                        spec.name,
                        raw_suffix,
                        stem=day.isoformat(),
                    )
                return HistoricalDateResult(
                    day=day,
                    url=url,
                    frame=frame,
                    raw_path=str(raw_path) if raw_path else None,
                    source_unavailable_reason=source_unavailable_reason,
                    **audit,
                )
        raise RuntimeError(f"historical response retry loop exhausted: {primary_url}")
    except Exception as exc:
        total_response_attempts += max(
            0,
            int(getattr(exc, "_stockagent_response_attempts", 0)),
        )
        return HistoricalDateResult(
            day=day,
            url=last_url,
            frame=pl.DataFrame(),
            error=str(exc),
            response_attempts=total_response_attempts,
        )
    finally:
        if args.sleep:
            time.sleep(max(0.0, float(args.sleep)))


def _download_historical(
    spec: DatasetSpec,
    args: argparse.Namespace,
    output_dir: Path,
) -> DownloadResult:
    with _historical_dataset_lock(output_dir, spec):
        return _download_historical_unlocked(spec, args, output_dir)


def _uses_elastic_daily_public_budget(spec, args, output_dir, *, replace_output):
    """Charge actual encoded growth for the canonical daily signal inputs."""
    if (getattr(args, "mode", None) != "daily" or replace_output
            or spec.name not in {"twse_daily_ohlcv", "tpex_daily_ohlcv", "twse_institutional_trades",
                                 "taifex_daily_options", "twse_api_exchangereport_twt84u"}):
        return False
    # The enrolled /srv path is a bind mount. realpath alone doesn't recognize
    # the repository alias, but both names must identify the *same directory*.
    try:
        return output_dir.samefile("/srv/stockagent-live/data_tw_public")
    except OSError:
        return False


def _download_historical_unlocked(
    spec: DatasetSpec,
    args: argparse.Namespace,
    output_dir: Path,
) -> DownloadResult:
    assert spec.url_template is not None
    parquet_path = output_dir / f"{spec.name}.parquet"
    plan = _plan_historical_download(spec, args, output_dir)
    cache = _prepare_historical_resume_cache(spec, args, output_dir, plan)
    dates = plan.dates

    working_path = cache.partial_path if plan.replace_output else parquet_path
    elastic_close = _uses_elastic_daily_public_budget(
        spec, args, output_dir, replace_output=plan.replace_output,
    )

    fetched_at = _now_utc()
    frames: list[pl.DataFrame] = []
    fetched_dates = 0
    empty_dates: set[date] = set()
    errors: dict[date, str] = {}
    data_dates: set[date] = set()
    new_rows = 0
    raw_path: str | None = None
    rows = _read_existing_row_count(working_path)
    wrote_any = source_exists(working_path)
    flush_every_dates = max(0, int(getattr(args, "flush_every_dates", 0) or 0))
    date_workers = max(1, int(getattr(args, "date_workers", 1) or 1))
    progress_iter = tqdm(
        total=len(dates),
        desc=f"{spec.name}:dates",
        unit="day",
        leave=False,
        mininterval=0.5,
        disable=not bool(getattr(args, "progress", True)),
    )

    def flush_frames(*, final: bool = False) -> None:
        nonlocal frames, rows, wrote_any
        if not frames:
            return
        incoming = pl.concat(frames, how="diagonal_relaxed")
        if DATE_COLUMN in incoming.columns:
            incoming = incoming.sort(DATE_COLUMN)
        rows = _write_parquet_merged(
            working_path,
            incoming,
            refresh=False,
            **({"reserve_as_written": True} if elastic_close else {}),
        )
        frames = []
        wrote_any = True
        if final or bool(getattr(args, "progress", True)):
            progress_iter.set_postfix(
                fetched=fetched_dates,
                empty=len(empty_dates),
                failed=len(errors),
                rows=rows,
                flushed=int(wrote_any),
            )

    def consume(result: HistoricalDateResult) -> None:
        nonlocal fetched_dates, new_rows, raw_path
        if result.error is not None:
            errors[result.day] = result.error
            _append_historical_journal_record(
                cache,
                spec,
                result,
                status="failed",
                source="network",
            )
        elif result.frame.is_empty():
            valid_source_unavailable = _source_unavailable_result_receipt_is_valid(
                output_dir,
                spec,
                result,
            )
            if (
                _requires_strict_session_calendar(spec, args)
                and not valid_source_unavailable
            ):
                message = (
                    f"official {spec.name} returned no rows on a verified open session"
                )
                errors[result.day] = message
                failed_result = HistoricalDateResult(
                    day=result.day,
                    url=result.url,
                    frame=result.frame,
                    raw_path=result.raw_path,
                    error=message,
                    http_status=result.http_status,
                    content_type=result.content_type,
                    content_length=result.content_length,
                    body_sha256=result.body_sha256,
                    body_snippet=result.body_snippet,
                    response_attempts=result.response_attempts,
                    source_unavailable_reason=result.source_unavailable_reason,
                )
                _append_historical_journal_record(
                    cache,
                    spec,
                    failed_result,
                    status="failed",
                    source="network",
                )
            elif result.day in plan.suspicious_dates and not valid_source_unavailable:
                message = "suspicious existing date returned no official rows"
                errors[result.day] = message
                failed_result = HistoricalDateResult(
                    day=result.day,
                    url=result.url,
                    frame=result.frame,
                    raw_path=result.raw_path,
                    error=message,
                )
                _append_historical_journal_record(
                    cache,
                    spec,
                    failed_result,
                    status="failed",
                    source="network",
                )
            else:
                empty_dates.add(result.day)
                _append_historical_journal_record(
                    cache,
                    spec,
                    result,
                    status="empty",
                    source="network",
                )
        else:
            frames.append(
                _append_common_columns(
                    result.frame, spec, fetched_at=fetched_at, url=result.url
                )
            )
            fetched_dates += 1
            new_rows += int(result.frame.height)
            data_dates.add(result.day)
            raw_path = result.raw_path or raw_path
            _append_historical_journal_record(
                cache,
                spec,
                result,
                status="data",
                source="network",
            )
            if flush_every_dates and len(frames) >= flush_every_dates:
                flush_frames()
        if bool(getattr(args, "progress", True)):
            progress_iter.set_postfix(
                fetched=fetched_dates,
                empty=len(empty_dates),
                failed=len(errors),
                rows=(rows + new_rows if not wrote_any else rows),
                mode=_canonical_mode(args.mode),
                date_workers=date_workers,
            )

    replacement_promoted = False
    try:
        with ThreadPoolExecutor(max_workers=date_workers) as executor:
            pending_days = iter(dates)
            max_in_flight = max(date_workers, date_workers * 2)
            futures: dict[Any, date] = {}

            def fill_in_flight() -> None:
                while len(futures) < max_in_flight:
                    try:
                        day = next(pending_days)
                    except StopIteration:
                        return
                    future = executor.submit(
                        _download_historical_date,
                        spec,
                        day,
                        args,
                        output_dir,
                    )
                    futures[future] = day

            fill_in_flight()
            while futures:
                completed, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in completed:
                    day = futures.pop(future)
                    try:
                        result = future.result()
                    except Exception as exc:
                        result = HistoricalDateResult(
                            day=day,
                            url="",
                            frame=pl.DataFrame(),
                            error=f"{type(exc).__name__}: {exc}",
                        )
                    consume(result)
                    progress_iter.update(1)
                fill_in_flight()
        flush_frames(final=True)
    finally:
        progress_iter.close()

    resolved_data_dates = set(cache.data_dates) | data_dates
    resolved_empty_dates = set(cache.empty_dates) | empty_dates
    resolved_data_dates.difference_update(errors)
    resolved_empty_dates.difference_update(errors)
    confirmed_empty_after = (
        set(resolved_empty_dates)
        if plan.replace_output
        else set(plan.confirmed_empty_dates) | set(empty_dates)
    )
    confirmed_empty_after.difference_update(
        resolved_data_dates | set(plan.existing_dates)
    )
    confirmed_empty_after.difference_update(errors)
    confirmed_source_unavailable_after = {
        day
        for day in confirmed_empty_after
        if _known_source_unavailable_reason(spec, day) is not None
    }
    staged_unresolved = (
        plan.all_weekdays - resolved_data_dates - resolved_empty_dates
    ) | set(errors)

    if (
        plan.replace_output
        and not staged_unresolved
        and wrote_any
        and source_exists(working_path)
    ):
        _validate_historical_partial_for_publish(
            spec,
            working_path,
            plan.all_weekdays,
            resolved_empty_dates,
        )
        _copy_file_atomic(working_path, parquet_path)
        replacement_promoted = True
        rows = _read_existing_row_count(parquet_path)
    elif not plan.replace_output:
        replacement_promoted = True

    coverage_complete, missing_after = _finish_historical_coverage_state(
        spec,
        args,
        output_dir,
        plan,
        data_dates=resolved_data_dates if plan.replace_output else data_dates,
        empty_dates=resolved_empty_dates if plan.replace_output else empty_dates,
        errors=errors,
        replacement_promoted=replacement_promoted,
    )
    if plan.replace_output and not bool(getattr(args, "resume", True)):
        working_path.unlink(missing_ok=True)

    if errors:
        examples = "; ".join(
            f"{day.isoformat()}={message}"
            for day, message in sorted(errors.items())[:5]
        )
        status = "failed"
        message = f"{len(errors)} date request(s) failed: {examples}"
    elif not coverage_complete:
        status = "incomplete"
        message = f"{missing_after} expected date(s) remain unchecked"
    elif fetched_dates or empty_dates:
        status = "ok"
        message = None
    else:
        status = "up_to_date"
        message = None

    return DownloadResult(
        spec.name,
        status,
        rows,
        str(parquet_path) if source_exists(parquet_path) else None,
        message=message,
        raw_path=raw_path,
        requested_dates=len(dates),
        fetched_dates=fetched_dates,
        skipped_dates=len(empty_dates) + len(errors),
        empty_dates=len(empty_dates),
        failed_dates=len(errors),
        missing_dates_before=len(plan.missing_before),
        missing_dates_after=missing_after,
        coverage_complete=coverage_complete,
        source_unavailable_dates=len(confirmed_source_unavailable_after),
    )


def _download_snapshot_url(
    spec: DatasetSpec, args: argparse.Namespace, output_dir: Path
) -> DownloadResult:
    assert spec.url is not None
    response = _http_get(
        spec.url,
        timeout=args.timeout,
        verify_ssl=bool(args.verify_ssl),
        retries=int(args.retries),
        retry_backoff=float(args.retry_backoff),
    )
    # The response completion, not request start, proves first observation.
    fetched_at = _now_utc()
    as_of_date = _snapshot_as_of_date()
    digest = hashlib.sha256(response.content).hexdigest()
    research_snapshot = "research_platform" in spec.tags
    raw_path: Path | None = None
    if not args.skip_raw:
        suffix = _suffix_from_url(spec.url, response.headers.get("content-type", ""))
        raw_path = _write_immutable_raw(
            response.content,
            output_dir / "raw" / spec.name,
            spec.name,
            suffix,
            stem=digest[:16],
        )
    if research_snapshot:
        payload = json.loads(response.content)
        if not isinstance(payload, list) or any(not isinstance(row, dict) or not row for row in payload):
            raise HistoricalResponseError(f"{spec.name}: expected the documented OpenAPI record array")
        frame = _frame_from_records(payload)
    else:
        frame = _parse_resource_bytes(response.content, url=spec.url)
    if frame.is_empty():
        return DownloadResult(
            spec.name, "empty", 0, None, raw_path=str(raw_path) if raw_path else None
        )
    frame = _append_common_columns(
        frame,
        spec,
        fetched_at=fetched_at,
        url=spec.url,
        as_of_date=as_of_date,
    ).with_columns(pl.lit(digest).alias("_payload_sha256"))
    parquet_path = output_dir / f"{spec.name}.parquet"
    previous_rows = _read_existing_row_count(parquet_path) if research_snapshot else 0
    rows = _write_parquet_merged(
        parquet_path,
        frame,
        refresh=False,
        **({"reserve_as_written": True} if _uses_elastic_daily_public_budget(
            spec, args, output_dir, replace_output=False) else {}),
    )
    return DownloadResult(
        spec.name,
        "ok",
        rows,
        str(parquet_path),
        raw_path=str(raw_path) if raw_path else None,
        fetched_dates=int(research_snapshot and rows > previous_rows),
        skipped_dates=int(research_snapshot and rows == previous_rows),
    )


def _recurring_rank_frame(payload: dict, month: date) -> pl.DataFrame:
    title = re.match(r"\s*(\d{2,3})年\s*(\d{1,2})月", str(payload.get("title", "")))
    groups = [(group.get("start"), group.get("span"), group.get("title"))
              for group in payload.get("groups", [])]
    if (payload.get("stat") != "OK" or not title
            or (int(title[1]) + 1911, int(title[2])) != (month.year, month.month)
            or groups[1:] != [(1, 3, "股票"), (4, 3, "ETF")]
            or payload.get("fields", [])[1:] != ["代號", "名稱", "交易戶數"] * 2):
        raise HistoricalResponseError(f"unexpected TWSE regular-investment month or columns: {month}")
    records = []
    seen = set()
    for row in payload["data"]:
        if len(row) != 7:
            raise HistoricalResponseError("invalid TWSE regular-investment row width")
        for group, start in (("stock", 1), ("etf", 4)):
            code, name, accounts = (str(cell).strip() for cell in row[start:start+3])
            if not code and not name and not accounts:
                continue
            rank = int(row[0])
            count = int(accounts.replace(",", ""))
            if not code or not name or rank < 1 or count < 0 or (group, rank) in seen:
                raise HistoricalResponseError("invalid TWSE regular-investment rank")
            seen.add((group, rank))
            records.append({"report_month": month.isoformat()[:7], "instrument_type": group,
                            "rank": rank, "symbol": code, "name": name, "trading_accounts": count})
    if not records:
        raise HistoricalResponseError("empty TWSE regular-investment ranking with OK status")
    return pl.DataFrame(records)


def _download_recurring_ranks(spec: DatasetSpec, args: argparse.Namespace, output_dir: Path) -> DownloadResult:
    path = output_dir / f"{spec.name}.parquet"
    prior = _read_existing(path)
    known = set(prior["report_month"]) if not prior.is_empty() else set()
    first = date.fromisoformat(spec.start_date)
    if args.start_date != "earliest":
        first = max(first, date.fromisoformat(str(args.start_date)).replace(day=1))
    last_closed = date.fromisoformat(_snapshot_as_of_date()).replace(day=1) - timedelta(days=1)
    last = min(last_closed, date.fromisoformat(resolve_end_date(str(args.end_date)))).replace(day=1)
    month = first
    missing, frames, errors = [], [], []
    fetched = skipped = requested = 0
    while month <= last:
        period = month.isoformat()[:7]
        if period in known and month < last and not args.refresh:
            skipped += 1
        else:
            requested += 1
            try:
                response = _http_get(spec.url, params={"date": month.strftime("%Y%m%d"), "response": "json"},
                    timeout=args.timeout, verify_ssl=args.verify_ssl, retries=args.retries, retry_backoff=args.retry_backoff)
                observed = _now_utc()
                raw = response.content
                digest = hashlib.sha256(raw).hexdigest()
                if not args.skip_raw:
                    _write_immutable_raw(raw, output_dir / "raw" / spec.name, spec.name, ".json",
                                         stem=f"{period}.{digest[:16]}")
                payload = response.json()
                if month == last and any(token in str(payload.get("stat", "")) for token in ("沒有符合", "大於資料庫最大月份")):
                    if period not in known:
                        missing.append(period)
                else:
                    frame = _recurring_rank_frame(payload, month)
                    prior_period = prior.filter(pl.col("report_month") == period) if period in known else None
                    if prior_period is not None and prior_period.sort("_downloaded_at_utc")["_payload_sha256"][-1] == digest:
                        skipped += 1
                    else:
                        frames.append(_append_common_columns(frame, spec, fetched_at=observed, url=response.url,
                            resource=period, as_of_date=_snapshot_as_of_date()).with_columns(
                            pl.lit(digest).alias("_payload_sha256")))
                        fetched += 1
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
                errors.append(f"{period}: {exc}")
                missing.append(period)
        month = (month + timedelta(days=32)).replace(day=1)
    rows = _write_parquet_merged(path, pl.concat(frames), refresh=False) if frames else prior.height
    return DownloadResult(spec.name, "failed" if errors else "pending_publication" if missing else "ok",
        rows, str(path) if source_exists(path) else None, message=" | ".join(errors) or None,
        requested_dates=requested, fetched_dates=fetched, skipped_dates=skipped, failed_dates=len(errors),
        missing_dates_after=len(missing), coverage_complete=not missing and rows > 0)


def _official_report_frame(spec: DatasetSpec, records: list[dict], period: str,
                           observed: str, url: str, raw_sha256: str) -> pl.DataFrame:
    content_sha256 = hashlib.sha256(json.dumps(records, ensure_ascii=False, sort_keys=True,
                                               default=str).encode("utf-8")).hexdigest()
    return _append_common_columns(
        pl.DataFrame(records, infer_schema_length=None), spec, fetched_at=observed, url=url,
        resource=period, as_of_date=observed_taipei_day(observed),
    ).with_columns(pl.lit(content_sha256).alias("_payload_sha256"),
                   pl.lit(raw_sha256).alias("_official_response_sha256"))


def observed_taipei_day(observed: str) -> str:
    return datetime.fromisoformat(observed).astimezone(timezone(timedelta(hours=8))).date().isoformat()


def _fetch_official_report(spec: DatasetSpec, args: argparse.Namespace, output_dir: Path, unit: str,
                           parse, *, params: dict[str, str] | None = None,
                           form: dict[str, str] | None = None,
                           reuse_empty: bool = False, reuse: bool = True,
                           suffix: str | None = None, cancel_event: threading.Event | None = None, on_verified_response=None,
                           retained_paths=None,
                           ) -> tuple[list[dict], str, str, str, str | None]:
    raw_dir = output_dir / "raw" / spec.name
    if spec.kind == "etf_issuer_holdings":
        raw_dir /= unit[:7]
    suffix = suffix or (".html" if form is not None else ".csv")
    if reuse and not args.refresh:
        # A parse or commit can fail after acquisition. Recover the exact
        # content-addressed response before requesting the same range again.
        named = re.compile(rf"{re.escape(unit)}\.([a-f0-9]{{24}}){re.escape(suffix)}")
        retained = []
        for path in raw_dir.glob(f"{unit}.*{suffix}") if retained_paths is None else retained_paths:
            match = named.fullmatch(path.name)
            if match and path.is_file() and not path.is_symlink():
                retained.append((path, match[1]))
        if len(retained) == 1:
            path, prefix = retained[0]
            raw = path.read_bytes()
            digest = hashlib.sha256(raw).hexdigest()
            if digest.startswith(prefix):
                try:
                    records = parse(raw)
                except (ValueError, KeyError, TypeError):
                    pass
                else:
                    if records or reuse_empty:
                        url = requests.Request("POST" if form else "GET", spec.url, params=params).prepare().url
                        checked = _now_utc()
                        if on_verified_response is not None:
                            on_verified_response(raw, checked, url, digest, records, True)
                        return records, checked, url, digest, str(path)

    options = dict(timeout=args.timeout, verify_ssl=args.verify_ssl, retries=args.retries,
                   retry_backoff=args.retry_backoff, params=params, retry_security_blocks=False)
    if cancel_event is not None:
        options.update(cancel_event=cancel_event, retries=0, verify_ssl=requests.certs.where())
    if form is not None:
        options["form"] = form
    response = _http_get(spec.url, **options)
    observed = _now_utc()
    raw = response.content
    digest = hashlib.sha256(raw).hexdigest()
    path = None if args.skip_raw else _write_immutable_raw(
        raw, raw_dir, spec.name, suffix, stem=f"{unit}.{digest[:24]}",
    )
    records = parse(raw)
    if on_verified_response is not None:
        on_verified_response(raw, observed, response.url, digest, records, False)
    return records, observed, response.url, digest, str(path) if path else None


def _report_state(path: Path) -> dict:
    if not path.is_file():
        return {}
    state = json.loads(path.read_bytes())
    if not isinstance(state, dict):
        raise ValueError(f"Invalid official report state: {path.name}")
    return state


def _download_settlement_defaults(spec: DatasetSpec, args: argparse.Namespace, root: Path) -> DownloadResult:
    from stockagent.live.market_status import tw_stock_clearing_day_closed
    from downloader.tw_research_official_reports import SettlementMaintenance, settlement_defaults, twse_empty_default_export

    path = root / f"{spec.name}.parquet"
    state_path = root / "state" / f"{spec.name}.json"
    state = _report_state(state_path)
    prior_rows = _read_existing_row_count(path)
    if not args.refresh and state.get("maintenance_retry_at_utc", "") > _now_utc():
        return DownloadResult(spec.name, "pending_publication", prior_rows, str(path) if prior_rows else None,
                              message="Official maintenance notice retained. Waiting for the next source check.",
                              coverage_complete=False)
    start, target = _historical_bounds(spec, args)
    latest_closed = date.fromisoformat(_snapshot_as_of_date()) - timedelta(days=1)
    end = min(target, latest_closed)
    cursor = state.get("checked_through") if prior_rows else None
    if cursor and not args.refresh:
        start = max(start, date.fromisoformat(cursor) + timedelta(days=1))
    if start > end:
        return DownloadResult(spec.name, "up_to_date", prior_rows, str(path) if prior_rows else None,
                              coverage_complete=bool(prior_rows))

    # A range containing only confirmed non-clearing dates has no new
    # settlement totals. Preserve the actual last observation and cursor.
    # Weekends alone are insufficient: some closures still clear trades.
    if (not args.refresh and cursor and prior_rows and state.get("coverage_complete") is True
            and not state.get("incomplete_window")
            and start == date.fromisoformat(cursor) + timedelta(days=1)
            and (end - start).days <= 31
            and all(tw_stock_clearing_day_closed(start + timedelta(days=n), parquet_root=root)
                    for n in range((end - start).days + 1))):
        return DownloadResult(spec.name, "up_to_date", prior_rows, str(path),
                              message="No clearing session since the last verified report.",
                              coverage_complete=True, skipped_dates=(end - start).days + 1)

    market = spec.source.lower()
    date_style = "%Y%m%d" if market == "twse" else "%Y/%m/%d"
    def parse(raw):
        return [] if market == "twse" and twse_empty_default_export(raw) else settlement_defaults(raw, market, start, end)
    unit = f"{start.isoformat()}_{end.isoformat()}"
    try:
        records, observed, url, digest, raw_path = _fetch_official_report(
            spec, args, root, unit, parse,
            params={"startDate": start.strftime(date_style), "endDate": end.strftime(date_style), "response": "csv"},
            reuse=state.get("incomplete_window") != unit,
        )
    except SettlementMaintenance as exc:
        digest = str(exc)
        observed = datetime.fromisoformat(_now_utc())
        attempts = int(state.get("maintenance_attempts", 0)) + 1
        if not args.skip_raw:
            _write_json(state_path, {**state, "coverage_complete": False, "maintenance_attempts": attempts,
                "maintenance_checked_at_utc": observed.isoformat(), "maintenance_sha256": digest,
                "maintenance_retry_at_utc": (observed + timedelta(seconds=min(900, 60 * 2 ** min(attempts-1, 4)))).isoformat()})
        return DownloadResult(spec.name, "pending_publication", prior_rows, str(path) if prior_rows else None,
                              message="TWSE returned its official maintenance page.", requested_dates=1, coverage_complete=False)
    daily: dict[str, list[dict]] = {}
    keys = set()
    for record in records:
        key = (record["date"], record["market"], record["report_type"], record["symbol"],
               record["source_market_position"])
        if key in keys:
            raise ValueError(f"Repeated official settlement-default key: {key}")
        keys.add(key)
        daily.setdefault(record["date"], []).append(record)
    venues = {market} if market == "twse" else {"tpex", "emerging"}
    covered = {date.fromisoformat(day) for day, values in daily.items()
               if {r["market"] for r in values if r["report_type"] == "market"} == venues}
    totals_through = max(covered, default=start - timedelta(days=1))
    if (end - start).days <= 31:
        # A later report cannot prove an intermediate missing clearing day.
        totals_through = start - timedelta(days=1)
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            if day not in covered and not tw_stock_clearing_day_closed(day, parquet_root=root):
                break
            totals_through = day
    else:
        try:
            trading_days, _ = _validated_taiex_session_dates(root, start, end)
        except RuntimeError:
            trading_days = set()
        missing = (trading_days | {date.fromisoformat(day) for day in daily}) - covered
        if missing:
            totals_through = min(totals_through, min(missing) - timedelta(days=1))
        else:
            while totals_through < end:
                next_day = totals_through + timedelta(days=1)
                if not tw_stock_clearing_day_closed(next_day, parquet_root=root):
                    break
                totals_through = next_day
    frames = [_official_report_frame(spec, day_rows, day, observed, url, digest)
              for day, day_rows in sorted(daily.items())]
    rows = _write_parquet_merged(path, pl.concat(frames, how="diagonal_relaxed"), refresh=False) if frames else prior_rows
    # The cursor extends only the continuous archive from its configured start.
    floor = date.fromisoformat(spec.start_date)
    if not args.skip_raw and (start == floor or cursor and start <= date.fromisoformat(cursor) + timedelta(days=1)):
        through = max(totals_through, date.fromisoformat(cursor) if cursor else floor - timedelta(days=1))
        _write_json(state_path, {"checked_through": through.isoformat(), "coverage_complete": through >= end,
                                 "last_observed_at_utc": observed, "raw_path": raw_path, "raw_sha256": digest,
                                 **({"incomplete_window": unit} if through < end else {})})
    return DownloadResult(spec.name, "ok" if totals_through >= end and rows else "pending_publication",
                          rows, str(path) if rows else None, raw_path=raw_path, requested_dates=1,
                          fetched_dates=int(rows > prior_rows), coverage_complete=totals_through >= end and bool(rows))


def _official_periods(start: date, end: date, months: int):
    month = date(start.year, (start.month - 1) // months * months + 1, 1)
    while month <= end:
        year, zero_month = divmod(month.year * 12 + month.month + months - 2, 12)
        last = date(year, zero_month + 1, monthrange(year, zero_month + 1)[1])
        if last > end:
            break
        yield month, last
        month = last + timedelta(days=1)


def _download_official_report_periods(spec: DatasetSpec, args: argparse.Namespace, root: Path) -> DownloadResult:
    from downloader.tw_research_official_reports import mops_etf_filing_index, mops_etf_holdings, tpex_recurring_rank

    path = root / f"{spec.name}.parquet"
    state_path = root / "state" / f"{spec.name}.json"
    receipt = _report_state(state_path)
    state = receipt.get("periods", {})
    prior = _read_existing_row_count(path)
    published = {}
    if prior and not args.refresh:
        counts = collect_parquet(path, lambda scan: scan.group_by("_resource").len())
        published = dict(counts.iter_rows())
    start, end = _historical_bounds(spec, args)
    today = date.fromisoformat(_snapshot_as_of_date())
    end = min(end, today)
    quarterly = spec.kind in {"etf_quarterly_holdings", "etf_filing_index"}
    periods = list(_official_periods(start, end, 3 if quarterly else 1))
    frames, errors = [], []
    fetched = skipped = pending = confirmed_empty = 0
    newest_raw_path = None

    def fetch(period):
        month, period_end = period
        key = period_end.isoformat()
        newest = period_end == periods[-1][1]
        previous = state.get(key, {})
        closing = quarterly and newest and today <= period_end + timedelta(days=31)
        params, form = None, None
        quarter = f"{(month.month - 1) // 3 + 1:02d}"
        if spec.kind == "etf_filing_index":
            style = dict(spec.request_params)["form_style"]
            fields = {"type": "06", "yy": str(month.year), "ss": quarter} if style == "assets" else {
                "submit_data": "06", "06year": str(month.year), "6season": quarter,
            }
            form = {"step": "1", "firstin": "1", "off": "1", **fields}
        elif quarterly:
            form = {"TYPEK": "all", "step": "1", "firstin": "true", "year": str(month.year - 1911),
                    "season": quarter, **dict(spec.request_params)}
        else:
            params = {"date": month.strftime("%Y/%m/%d"), "response": "csv"}

        def parse(raw):
            if spec.kind == "etf_filing_index":
                return mops_etf_filing_index(raw, period_end, spec.table_mode)
            return mops_etf_holdings(raw, period_end) if quarterly else tpex_recurring_rank(raw, month)

        try:
            return key, _fetch_official_report(spec, args, root, key, parse, params=params, form=form,
                                               reuse_empty=not newest,
                                               reuse=not (closing and previous and published.get(key))), None
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, requests.RequestException) as error:
            return key, None, f"{key}: {error}"

    work = []
    newest_key = periods[-1][1].isoformat() if periods else None
    recent_publication = any(published.get(period_end.isoformat(), 0) for _, period_end in periods[-4:])
    expect_latest = not quarterly or recent_publication or bool(
        newest_key and today <= date.fromisoformat(newest_key) + timedelta(days=31))
    for month, period_end in reversed(periods):
        key = period_end.isoformat()
        previous = state.get(key, {})
        newest = key == newest_key
        # Filings may arrive separately over the first month of the next
        # quarter. A partial first publication must not freeze its cohort.
        closing = quarterly and newest and today <= period_end + timedelta(days=31)
        if not args.refresh and _report_period_can_reuse(
                root, spec, previous, published.get(key, 0), newest and expect_latest, closing=closing):
            skipped += 1
            pending += previous["rows"] == 0 and newest and expect_latest
        else:
            work.append((month, period_end))

    # The plan has no mutations while the shared HTTP clients are running.
    # Parse/commit results in coherent period order even if a call is slow.
    if work:
        with ThreadPoolExecutor(max_workers=min(len(work), args.date_workers)) as executor:
            responses = list(executor.map(fetch, work))
        for key, fetched_result, error in responses:
            if error:
                errors.append(error)
                continue
            records, observed, url, digest, raw_path = fetched_result
            if raw_path:
                newest_raw_path = newest_raw_path or raw_path
                state[key] = {"rows": len(records), "raw_path": raw_path, "raw_sha256": digest,
                              "observed_at_utc": observed}
            if records:
                if not quarterly:
                    for record in records:
                        record["date"] = key
                frames.append(_official_report_frame(spec, records, key, observed, url, digest))
                fetched += 1
            else:
                confirmed_empty += 1
                pending += key == newest_key and expect_latest
    rows = _write_parquet_merged(path, pl.concat(frames, how="diagonal_relaxed"), refresh=False) if frames else prior
    if not args.skip_raw and (work or not state_path.exists()):
        _write_json(state_path, {"periods": state, "coverage_complete": bool(periods) and not errors and not pending})
    return DownloadResult(spec.name, "failed" if errors else "pending_publication" if pending else
                          "ok" if rows > prior else "up_to_date" if rows else "empty", rows, str(path) if rows else None,
                          message=" | ".join(errors) or None, raw_path=newest_raw_path, requested_dates=len(work),
                          fetched_dates=fetched if rows > prior else 0, skipped_dates=skipped, empty_dates=confirmed_empty,
                          failed_dates=len(errors), missing_dates_after=len(errors) + pending,
                          coverage_complete=not errors and not pending and bool(rows))


def _report_period_can_reuse(root: Path, spec: DatasetSpec, previous: dict, rows: int, newest: bool,
                             *, closing: bool = False) -> bool:
    if not previous:
        return False
    raw = Path(previous["raw_path"])
    if not raw.is_file() or not raw.resolve().is_relative_to((root / "raw" / spec.name).resolve()):
        return False
    same_day = observed_taipei_day(previous["observed_at_utc"]) == _snapshot_as_of_date()
    if previous["rows"]:
        return rows >= previous["rows"] and (not closing or same_day)
    return not newest or same_day


def _record_etf_progress(state_path: Path, progress: dict, rows: int, *,
                         started: float, advanced: int, attempted: int) -> None:
    path = state_path.with_suffix(".progress.json")
    samples = list(_report_state(path).get("recent_rounds", ()))
    if attempted:
        samples = [*samples[-4:], {"observed_at_utc": _now_utc(), "advanced": max(0, advanced),
                                   "attempted": attempted, "elapsed_seconds": round(time.monotonic() - started, 3)}]
        if isinstance(progress.get("latest_round_transport"), dict):
            samples[-1]["provider_requests"] = progress["latest_round_transport"].get("start_slots")
    _write_json(path, {**progress, "rows": rows, "observed_at_utc": _now_utc(), "recent_rounds": samples})


def _fetch_uobam_etf_workbook(url: str, args: argparse.Namespace) -> requests.Response:
    import ssl

    # This issuer omits its intermediate. Add the documented intermediate
    # to a per-request CA bundle and retain ordinary root/hostname checks.
    roots = requests.certs.where()
    certificate = _http_get("https://secure.globalsign.com/cacert/chunghwatelecomgccr46ovtlsca2025.crt",
                            timeout=args.timeout, verify_ssl=roots, retries=0).content
    if hashlib.sha256(certificate).hexdigest() != "da1ee3b14a2e562bec2ad5e543548e0bb583296e39fadf69a8a13f30f0ac4dc5":
        raise ValueError("UOB issuer intermediate changed")
    with tempfile.NamedTemporaryFile() as bundle:
        bundle.write(Path(roots).read_bytes() + b"\n" + ssl.DER_cert_to_PEM_cert(certificate).encode("ascii"))
        bundle.flush()
        return _http_get(url, timeout=args.timeout, verify_ssl=bundle.name, retries=args.retries,
                         retry_backoff=args.retry_backoff, retry_security_blocks=False)


def _fetch_twse_fund_financial_report(filename: str, args: argparse.Namespace, *, expected_size: int | None = None,
                                      issuer: str = "A00037") -> requests.Response:
    origin = "https://doc.twse.com.tw"
    endpoint = f"{origin}/server-java/t57sb01"
    options = dict(timeout=max(args.timeout, 60), verify_ssl=requests.certs.where(), retries=0,
                   retry_security_blocks=False)
    if not re.fullmatch(r"[A-Z0-9]+", issuer) or not re.fullmatch(rf"\d{{4}}_\d{{2}}_{issuer}_\w+\.pdf", filename):
        raise ValueError("TWSE fund report filename differs from the requested issuer")
    form = {"colorchg": "1", "step": "9", "kind": "D", "co_id": issuer, "filename": filename, "DEBUG": ""}
    page = _http_get(endpoint, form=form, **options)
    links = re.findall(rb'href=[\"\'](/pdf/[0-9A-Z_a-z.]+)[\"\']', page.content)
    pattern = rf"/pdf/{re.escape(filename.removesuffix('.pdf'))}_\d{{8}}_\d{{6}}[.]pdf"
    matches = {link.decode("ascii") for link in links if re.fullmatch(pattern, link.decode("ascii"))}
    if page.url != endpoint or len(matches) != 1:
        raise ValueError("TWSE did not disclose an exact download link for the financial report")
    path = matches.pop()
    # Published length bounds the whole body, the socket bounds read stalls and
    # the scheduled owner bounds the run. A healthy transfer needs no guessed
    # minimum sustained byte rate.
    response = _http_get(origin + path, expected_response_bytes=expected_size,
                         response_body_timeout=options["timeout"] + 300, **options)
    if response.url != origin + path or expected_size is not None and len(response.content) != expected_size:
        response.close()
        raise ValueError("TWSE financial report download identity or advertised file size differs")
    return response


def _retained_fund_statement(filename: str, digest: str) -> tuple[bytes, str] | None:
    # Official files can be reviewed while the shared working-table lease is
    # busy. Adopt only a source-pinned original and its own observation clock.
    folder = REPO_ROOT / "artifacts/data_refresh/tw_public/etf-filings/financial-statements"
    meta = folder / (filename + ".receipt.json")
    path = folder / filename
    if not meta.is_file() or not path.is_file() or path.is_symlink() or meta.is_symlink():
        return None
    info = _report_state(meta)
    url = info.get("source_url", "")
    direct = re.fullmatch(r"https://doc\.twse\.com\.tw/pdf/" + re.escape(filename[:-4]) + r"_\d{8}_\d{6}\.pdf", url)
    parts = re.fullmatch(r"(\d{4})_\d{2}_([A-Z\d]+)_[A-Za-z\d_]+\.pdf", filename)
    retained = bool(parts and info.get("acquisition") == "retained_official_receipt" and url ==
                    f"https://doc.twse.com.tw/server-java/t57sb01?step=1&colorchg=1&co_id={parts[2]}&year={int(parts[1])-1911}&mtype=D&CK=4&fund_no=")
    if (info.get("state") != "source_archived" or info.get("file") != filename or info.get("sha256") != digest
            or not (direct or retained)):
        return None
    try:
        observed = datetime.fromisoformat(info["observed_at_utc"])
    except (ValueError, TypeError, KeyError):
        return None
    if not observed.tzinfo or observed > datetime.now(timezone.utc):
        return None
    raw = path.read_bytes()
    if (len(raw) != info.get("catalog_size_bytes") or not raw.startswith(b"%PDF-")
            or hashlib.sha256(raw).hexdigest() != digest):
        return None
    return raw, observed.isoformat()


def _yuanta_quarter_portfolio_references(root: Path, filings: dict[str, dict]) -> dict[str, dict]:
    """Link a missing quarterly report to positions already acquired from its issuer."""
    from downloader.tw_research_official_reports import yuanta_etf_holdings

    name = "yuanta_passive_etf_daily_holdings"
    path = root / f"{name}.parquet"
    if not filings or not source_exists(path):
        return {}
    periods = {date.fromisoformat(row["date"]) for row in filings.values()}
    calendar, _ = _validated_taiex_session_dates(root, min(periods) - timedelta(days=14), max(periods))
    sessions = {period: max((day for day in calendar if period - timedelta(days=14) <= day <= period), default=None)
                for period in periods}
    targets = {(row["fund_symbol"], day.isoformat()): key for key, row in filings.items()
               if (day := sessions[date.fromisoformat(row["date"])]) is not None}
    fields = ["asset_type", "holding_row", "asset_symbol", "contract_month", "quantity", "quantity_unit", "holding_weight_pct"]
    if not targets:
        return {}
    frame = collect_parquet(path, lambda scan: scan.filter(
        pl.col("fund_symbol").is_in(sorted({sym for sym, _ in targets}))
        & pl.col("date").is_in(sorted({day for _, day in targets}))
    ).select("fund_symbol", "date", "source_announcement_date", "_resource", "_official_response_sha256",
             "_downloaded_at_utc", *fields))
    result = {}
    for (symbol, held, announcement, resource), group in frame.sort("source_announcement_date").group_by(
            ["fund_symbol", "date", "source_announcement_date", "_resource"], maintain_order=True):
        filing = targets.get((symbol, held))
        if not filing or filing in result or resource != f"{announcement}.{symbol}":
            continue
        identities = group.select("_official_response_sha256", "_downloaded_at_utc").unique().rows()
        if len(identities) != 1:
            continue
        digest, observed = identities[0]
        if not re.fullmatch(r"[0-9a-f]{64}", digest or ""):
            continue
        raw_path = root / "raw" / name / announcement[:7] / f"{resource}.{digest[:24]}.json"
        if raw_path.is_symlink() or not raw_path.is_file():
            continue
        raw = raw_path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            continue
        try:
            rows = yuanta_etf_holdings(raw, symbol, date.fromisoformat(announcement))
        except (ValueError, KeyError, TypeError):
            continue
        if (not rows or any(row["date"] != held for row in rows) or
                sorted(tuple(row[field] for field in fields) for row in rows) != sorted(group.select(fields).rows())):
            continue
        result[filing] = {"dataset": name, "resource": resource, "raw_sha256": digest, "rows": len(rows),
                          "portfolio_date": held, "announcement_date": announcement, "observed_at_utc": observed,
                          "coverage": "issuer_reported_instrument_positions"}
    return result


def _mops_pdf_revision(url: str, retained: Path, receipt: dict, timeout: int) -> dict:
    """Check the official file's validators without redownloading its retained PDF."""
    limiter = _tw_public_request_limiter(url)
    limiter.wait()
    response = _mops_system_tls_response(url, "HEAD", headers={"User-Agent": USER_AGENT}, timeout=timeout)
    headers = response.headers
    if response.status_code != 200 or headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/pdf":
        if response.status_code in (429, 503):
            limiter.defer(_yuanta_cooldown_seconds(response, datetime.now(timezone.utc), 30))
        raise ValueError(f"official PDF metadata unavailable ({response.status_code})")
    size = headers.get("Content-Length", "")
    etag, modified = headers.get("ETag"), headers.get("Last-Modified")
    old = receipt.get("source_revision_probe") or {}
    changed = size.isdecimal() and int(size) != retained.stat().st_size
    if old.get("for_sha256") == receipt["sha256"] and old.get("etag") and etag:
        changed |= old["etag"] != etag
    if modified:
        clock = parsedate_to_datetime(modified)
        fetched = datetime.fromisoformat(receipt["observed_at_utc"])
        if clock.tzinfo and fetched.tzinfo:
            changed |= clock > fetched
        if old.get("for_sha256") == receipt["sha256"] and old.get("last_modified"):
            changed |= old["last_modified"] != modified
    return {"for_sha256": receipt["sha256"], "etag": etag, "last_modified": modified,
            "content_length": int(size) if size.isdecimal() else None, "changed": bool(changed)}


def _download_etf_pdf_holdings(spec: DatasetSpec, args: argparse.Namespace, root: Path) -> DownloadResult:
    from downloader.tw_research_official_reports import (
        CATHAY_ANNUAL_REPORTS, CATHAY_HALF_YEAR_COMPLETE_COVERAGE, CATHAY_HALF_YEAR_DOCUMENTS,
        CATHAY_HALF_YEAR_FILENAME, CATHAY_HALF_YEAR_FILING_PATH,
        CATHAY_HALF_YEAR_SHA256, CTBC_REVIEWED_SCAN_PATH,
        FUBON_INDIA_REVIEWED_PATH, FUBON_REVIEWED_SCAN_PATH, FUBON_REVIEWED_SCANS,
        cathay_00658l_half_year_positions, cathay_reviewed_annual_positions, fubon_bond_holdings, kgi_bond_holdings,
        mops_etf_pdf_holdings, uobam_bond_holdings, reviewed_exchange_statements, reviewed_exchange_statement_positions,
    )
    from downloader.tw_etf_offshore_ocr import apply_reviewed_scan_names, reviewed_scan_names
    from downloader.tw_etf_financial_supplement import BOND_PRIMARY, BOND_STATEMENTS, bond_filing_positions
    from downloader.tw_etf_yuanta_bitmap import REPORTS as yuanta_bitmap_reports
    from downloader.tw_etf_sitca import URL as sitca_url, holdings as sitca_holdings
    from downloader.tw_etf_vector_ocr import FILING_PATH as vector_filing_path, PAGE_COUNT as vector_page_count

    issuer_parsers = {"uobam": uobam_bond_holdings, "kgi": kgi_bond_holdings, "fubon": fubon_bond_holdings}
    bond_filename, _, _, bond_digest, *_ = BOND_STATEMENTS[("00884B", "2021-06-30")]
    financial_reports = {
        BOND_PRIMARY: (bond_filename, bond_digest,
                       "https://doc.twse.com.tw/server-java/t57sb01?step=1&colorchg=1&co_id=A00026&year=110&mtype=D&CK=4&fund_no=",
                       bond_filing_positions),
        CATHAY_HALF_YEAR_FILING_PATH: (CATHAY_HALF_YEAR_FILENAME, CATHAY_HALF_YEAR_SHA256,
                                     CATHAY_HALF_YEAR_DOCUMENTS, cathay_00658l_half_year_positions),
        **{key: (filename, digest, "https://doc.twse.com.tw/server-java/t57sb01?step=1&colorchg=1&co_id=A00037"
                f"&year={int(as_of[:4]) - 1911}&mtype=D&CK=4&fund_no=", cathay_reviewed_annual_positions)
           for key, (filename, digest, _, as_of, _) in CATHAY_ANNUAL_REPORTS.items()},
        **{key: (r["file"], r["sha256"], f"https://doc.twse.com.tw/server-java/t57sb01?step=1&colorchg=1&co_id={r['manager_code']}"
                f"&year={int(r['date'][:4])-1911}&mtype=D&CK=4&fund_no=", reviewed_exchange_statement_positions)
           for key, r in reviewed_exchange_statements().items()},
    }
    path = root / f"{spec.name}.parquet"
    state_path = root / "state" / f"{spec.name}.json"
    raw_dir = root / "raw" / spec.name
    started = time.monotonic()
    time_limit = getattr(args, "max_background_seconds", None)
    checkpoint = _report_state(state_path)
    previous = checkpoint.get("filings", {})
    association_root = REPO_ROOT / "artifacts/data_refresh/tw_public/etf-filings/association-quarterly"
    association_state = _report_state(association_root / "index.json")
    association = {key: rec for key, rec in association_state.get("matched", {}).items()
                   if association_state.get("contract") == "sitca_etf_quarterly_gap_supplement_v1"
                   and previous.get(key, {}).get("state") in {"parse_pending", "verified_partial"}
                   and key not in financial_reports and key not in _MOPS_ETF_ISSUER_REPLACEMENTS and key not in yuanta_bitmap_reports}
    prior = _read_existing_row_count(path)
    published = {}
    if prior and not args.refresh:
        counts = collect_parquet(path, lambda scan: scan.group_by("_resource").len())
        published = dict(counts.iter_rows())
    start, end = (value.isoformat() for value in _historical_bounds(spec, args))
    candidates = {}
    indexes_ready = True
    for index in OFFICIAL_ETF_FILING_INDEXES:
        receipt = _report_state(root / "state" / f"{index.name}.json")
        indexes_ready &= receipt.get("coverage_complete") is True
        index_path = root / f"{index.name}.parquet"
        if not source_exists(index_path):
            continue
        fields = ["date", "market", "fund_symbol", "fund_name", "manager_code", "manager_name", "filing_path"]
        newest = collect_parquet(index_path, lambda scan: (scan.filter(pl.col("date").is_between(pl.lit(start), pl.lit(end)))
            .sort("_downloaded_at_utc").unique(subset="filing_path", keep="last").select(fields)))
        for row in newest.iter_rows(named=True):
            candidates[row["filing_path"]] = row

    by_fund = {}
    for resource, row in candidates.items():
        key = (row["date"], row["market"], row["manager_code"], row["fund_symbol"])
        by_fund.setdefault(key, []).append(resource)
    aliases = {}
    counter_portfolios = {}
    for resource, row in candidates.items():
        primary = _MOPS_ETF_COUNTERS.get((row["manager_code"], row["fund_symbol"]))
        if primary and "加掛" in row["fund_name"]:
            targets = by_fund.get((row["date"], row["market"], row["manager_code"], primary), ())
            if len(targets) == 1:
                counter_receipt = previous.get(resource, {})
                if (counter_receipt.get("state") == "published" and counter_receipt.get("portfolio_primary_symbol") == primary
                        and published.get(resource) == counter_receipt.get("rows") and targets[0] not in published):
                    # A later index correction can add the primary URL. Its
                    # existing, verified portfolio remains the single copy.
                    aliases[targets[0]] = resource
                    counter_portfolios[resource] = primary
                else:
                    aliases[resource] = targets[0]
            elif not targets:
                counter_portfolios[resource] = primary

    alternate_sources = {}
    for key, row in candidates.items():
        old = previous.get(key, {})
        if old.get("state") != "parse_pending" or old.get("alternate_source_url") or not old.get("raw_file"):
            continue
        evidence = re.fullmatch(r"PDF fund or period does not match the MOPS index: \['(00[0-9A-Z]{2,10})'\], \[\((\d{4}), ([1-4])\)\]",
                                old.get("error", ""))
        period = date.fromisoformat(row["date"])
        if evidence and (period.year, (period.month - 1) // 3 + 1) == (int(evidence[2]), int(evidence[3])):
            identity = (row["date"], row["market"], row["manager_code"], evidence[1])
            alternate_sources.setdefault(identity, []).append((key, old))
    # The rejected code is a routing hint. The full parser must still prove
    # the new fund/quarter and all holdings from the original response.
    reassignments = {targets[0]: options[0] for identity, options in alternate_sources.items()
                     if len(options) == 1 and len(targets := by_fund.get(identity, ())) == 1
                     and previous.get(targets[0], {}).get("state") == "parse_pending" and targets[0] != options[0][0]}

    def fetch(item):
        resource, filing = item
        receipt = previous.get(resource, {})
        replacement = _MOPS_ETF_ISSUER_REPLACEMENTS.get(resource)
        financial_report = financial_reports.get(resource)
        if replacement and replacement[2] == "fubon":
            suffix, signature = ".html", b"<!DOCTYPE html>"
        else:
            suffix, signature = (".xlsx", b"PK\x03\x04") if replacement else (".pdf", b"%PDF-")
        url = replacement[0] if replacement else financial_report[2] if financial_report else spec.url + resource
        folder = raw_dir / filing["date"]
        stem = f"{filing['fund_symbol']}.{hashlib.sha256(resource.encode()).hexdigest()[:16]}"
        cache = raw_dir / receipt["raw_file"] if receipt.get("raw_file") else None
        try:
            if receipt.get("source_revision_pending"):
                url = spec.url + resource
                response = _http_get(url, timeout=args.timeout, verify_ssl=requests.certs.where(), retries=args.retries,
                                     retry_backoff=args.retry_backoff, retry_security_blocks=False)
                raw = response.content
                if response.url != url or not raw.startswith(b"%PDF-"):
                    raise ValueError("revised MOPS filing did not supply its own PDF")
                digest = hashlib.sha256(raw).hexdigest()
                stored = None if args.skip_raw else _write_immutable_raw(raw,folder,spec.name,".pdf",stem=f"{stem}.{digest}")
                return resource,raw,url,_now_utc(),stored,None,True
            supplemental = association.get(resource)
            if supplemental and not receipt.get("source_revision_pending"):
                digest = supplemental["sha256"]
                relative = supplemental["relative_path"]
                if (not re.fullmatch(r"tables/\d{6}-A\d{4}\."+re.escape(digest)+r"\.html", relative)
                        or not re.fullmatch(r"[a-f0-9]{64}", digest) or supplemental["source_url"] != sitca_url):
                    raise ValueError("SITCA local index has an invalid official document identity")
                original = association_root / relative
                raw = original.read_bytes()
                if original.is_symlink() or hashlib.sha256(raw).hexdigest() != digest:
                    raise ValueError("SITCA local original failed readback")
                stored = None if args.skip_raw else _write_immutable_raw(raw, folder, spec.name, ".html",
                    stem="sitca-"+Path(relative).stem)
                return resource,raw,sitca_url,supplemental["observed_at_utc"],stored,None,False
            if not args.refresh and not receipt.get("source_revision_pending"):
                if (alternate := reassignments.get(resource)) and not (replacement or financial_report):
                    source_key, sibling = alternate
                    source = raw_dir / sibling["raw_file"]
                    if source.parent == folder and source.is_file() and not source.is_symlink():
                        raw = source.read_bytes()
                        if raw.startswith(b"%PDF-") and hashlib.sha256(raw).hexdigest() == sibling["sha256"]:
                            return resource, raw, spec.url + source_key, sibling["observed_at_utc"], source, None, False
                if swap := _MOPS_ETF_SWAPPED_2019_Q4.get(resource):
                    symbol, digest = swap
                    alternate = resource.replace(f"_{filing['fund_symbol']}_", f"_{symbol}_")
                    alias_stem = f"{symbol}.{hashlib.sha256(alternate.encode()).hexdigest()[:16]}"
                    source = folder / f"{alias_stem}.{digest}.pdf"
                    if source.is_file() and not source.is_symlink():
                        raw = source.read_bytes()
                        if hashlib.sha256(raw).hexdigest() == digest and raw.startswith(signature):
                            sibling = previous.get(alternate, {})
                            observed = sibling.get("observed_at_utc") if sibling.get("sha256") == digest else None
                            return resource, raw, spec.url + alternate, observed or _now_utc(), source, None, False
                if financial_report:
                    exact = folder / f"{stem}.{financial_report[1]}.pdf"
                    retained = [exact] if exact.is_file() else []
                else:
                    retained = [cache] if cache and cache.suffix == suffix and cache.is_file() else list(folder.glob(f"{stem}.*{suffix}"))
                if len(retained) == 1:
                    prior_file = retained[0]
                    if prior_file.parent == folder and prior_file.is_file() and not prior_file.is_symlink():
                        raw = prior_file.read_bytes()
                        digest = hashlib.sha256(raw).hexdigest()
                        if prior_file.name == f"{stem}.{digest}{suffix}" and raw.lstrip().startswith(signature):
                            observed = receipt.get("observed_at_utc") if receipt.get("sha256") == digest else None
                            return resource, raw, url, observed or _now_utc(), prior_file, None, False
            if financial_report and (saved := _retained_fund_statement(financial_report[0], financial_report[1])):
                raw, observed = saved
                stored = None if args.skip_raw else _write_immutable_raw(raw, folder, spec.name, suffix,
                    stem=f"{stem}.{financial_report[1]}")
                return resource, raw, url, observed, stored, None, False
            if financial_report:
                response = _fetch_twse_fund_financial_report(financial_report[0], args, issuer=filing["manager_code"])
            elif replacement and replacement[2] == "uobam":
                response = _fetch_uobam_etf_workbook(url, args)
            else:
                response = _http_get(url, timeout=max(args.timeout, _MOPS_ETF_EXTENDED_TIMEOUT.get(resource, 0)),
                                     verify_ssl=requests.certs.where() if replacement else args.verify_ssl, retries=args.retries,
                                     retry_backoff=args.retry_backoff, retry_security_blocks=False)
            if (not financial_report and response.url != url) or not response.content.lstrip().startswith(signature):
                raise ValueError("ETF filing received an unexpected URL or format")
            raw = response.content
            digest = hashlib.sha256(raw).hexdigest()
            if financial_report and digest != financial_report[1]:
                raise ValueError("TWSE fund financial report bytes differ from the reviewed document")
            stored = None if args.skip_raw else _write_immutable_raw(raw, folder, spec.name, suffix, stem=f"{stem}.{digest}")
            return resource, raw, url, _now_utc(), stored, None, True
        except (OSError, ValueError, RuntimeError, requests.RequestException) as error:
            return resource, None, url, _now_utc(), None, str(error), False

    active_date = max((r["date"] for r in candidates.values()), default="")
    present_funds = {r["fund_symbol"] for r in candidates.values() if r["date"] == active_date}
    ordered = sorted(candidates.items(), key=lambda item: (item[1]["date"], item[1]["fund_symbol"], item[0]), reverse=True)
    identity_version = 2
    parse_version = 7
    parse_versions = {vector_filing_path: 6, CATHAY_HALF_YEAR_FILING_PATH: 15}
    parse_versions.update(dict.fromkeys(CATHAY_ANNUAL_REPORTS, 10))
    parse_versions.update({key: 8 for key in candidates
                           if key in _MOPS_ETF_SWAPPED_2019_Q4 or key == FUBON_REVIEWED_SCAN_PATH
                           or (previous.get(key, {}).get("error", "").startswith("Unsupported MOPS PDF holdings page"))})
    parse_versions.update({key: 9 for key, row in candidates.items() if row["manager_code"] == "A00025"})
    parse_versions.update({key: 12 for key, row in candidates.items()
                           if key in reassignments or row["manager_code"] in {"A00022", "A00026", "A00043"}
                           or (row["manager_code"], row["fund_symbol"]) == ("A00041", "008201")})
    parse_versions.update({key: 13 for key, row in candidates.items() if previous.get(key, {}).get('state') == 'parse_pending'
                           and (row['manager_code'] in {'A00010', 'A00041'}
                                or previous[key].get('error', '').startswith('CTBC scan')
                                or previous[key].get('error', '').endswith("'―'")
                                or (row['manager_code'] == 'A00037'
                                    and previous[key].get('error') == 'Missing holdings or discrepant MOPS PDF filing date'))})
    parse_versions[CTBC_REVIEWED_SCAN_PATH] = 14
    parse_versions.update({key: 17 for key, row in candidates.items() if previous.get(key, {}).get("state") == "parse_pending"
                           and (row["manager_code"] == "A00047"
                                or (row["manager_code"], row["fund_symbol"]) == ("A00025", "00838B"))})
    closing_calendar_managers = {"A00001", "A00016", "A00026", "A00037", "A00047", "5801"}
    parse_versions.update({key: 18 for key, row in candidates.items() if previous.get(key, {}).get("state") == "parse_pending"
                           and (key in counter_portfolios or row["manager_code"] in closing_calendar_managers | {"A00045"})})
    parse_versions.update({key: 19 for key, row in candidates.items() if row["manager_code"] == "A00026"
                           and previous.get(key, {}).get("state") == "parse_pending"
                           and (previous[key].get("error") or "").startswith("CTBC scan")})
    parse_versions.update({key: 20 for key, row in candidates.items() if row["manager_code"] == "A00005"
                           and previous.get(key, {}).get("state") == "parse_pending"
                           and (previous[key].get("error") or "").startswith("Unsupported MOPS PDF holdings page")})
    parse_versions.update({key: 21 for key, row in candidates.items() if previous.get(key, {}).get("state") == "parse_pending"
                           and (row["manager_code"] == "A00045" or row["manager_code"] == "A00037"
                                and (row["date"] == "2016-12-31" or (previous[key].get("error") or "").startswith(
                                    "Unexpected PDF holdings number:")))})
    parse_versions.update({key: 22 for key, row in candidates.items() if row["manager_code"] == "A00037"
                           and previous.get(key, {}).get("state") == "parse_pending"
                           and (row["fund_symbol"], row["date"]) in {("00656R", "2016-12-31"), ("00669R", "2016-12-31"),
                               ("00656R", "2018-06-30"), ("00736", "2018-06-30"), ("00732", "2023-03-31")}})
    parse_versions.update({key: 23 for key in FUBON_REVIEWED_SCANS
                           if previous.get(key, {}).get("state") == "parse_pending"})
    parse_versions.update({key: 24 for key, row in candidates.items() if row["manager_code"] == "A00025"
                           and row["fund_symbol"] == "00858" and previous.get(key, {}).get("state") == "parse_pending"})
    parse_versions.update({key: 25 for key, row in candidates.items() if previous.get(key, {}).get("state") == "parse_pending"
                           and (key == FUBON_INDIA_REVIEWED_PATH or (row["fund_symbol"], row["date"]) in {
                               ("00851", "2025-03-31"), ("00981B", "2026-03-31"), ("00864B", "2022-09-30"),
                               ("00982T", "2025-12-31"), ("00911", "2024-03-31")})})
    parse_versions.update({key: 26 for key, row in candidates.items() if row["manager_code"] == "A00026"
                           and row["fund_symbol"] in {"00847B", "00848B", "00864B"}
                           and "2019-12-31" <= row["date"] <= "2020-09-30"
                           and previous.get(key, {}).get("state") == "parse_pending"})
    parse_versions.update({key: 28 for key in candidates if key in {"/nas/t78fun/2019/A00005_06_06_00707R_201902.pdf",
                                                                   "/nas/t78fun/2023/A00037_05_06_00736_202304.pdf"}})
    parse_versions.update({key: 29 for key, report in financial_reports.items()
                           if previous.get(key, {}).get("state") in {"parse_pending", "verified_partial"}
                           and previous[key].get("sha256") != report[1]})
    parse_versions.update(dict.fromkeys(yuanta_bitmap_reports, 30))
    parse_versions.update({k:31 for k,v in association.items() if previous[k].get("sha256") != v.get("sha256")})
    parse_versions.update({k:32 for k,r in candidates.items() if r["manager_code"] in {"A00005","A00037"} and k not in
                           financial_reports and k not in association and previous.get(k,{}).get("state")=="parse_pending"
                           and previous[k].get("error","").startswith("Unsupported MOPS PDF holdings page 1")})
    calendar_periods = {date.fromisoformat(row["date"]) for key, row in candidates.items()
                        if row["manager_code"] in closing_calendar_managers
                        and previous.get(key, {}).get("state") == "parse_pending"
                        and previous[key].get("parse_version", 0) < parse_versions.get(key, parse_version)}
    last_sessions = {}
    if calendar_periods:
        try:
            calendar, _ = _validated_taiex_session_dates(root, min(calendar_periods) - timedelta(days=14), max(calendar_periods))
        except (ValueError, RuntimeError, OSError):
            calendar = set()  # Unverified session dates cannot broaden PDF admission.
        for period in calendar_periods:
            eligible = [day for day in calendar if period - timedelta(days=14) <= day <= period]
            if eligible:
                last_sessions[period.isoformat()] = max(eligible).isoformat()
    today = _snapshot_as_of_date()
    skipped = 0
    repair, current, historical = [], [], []
    review_keys = set()
    review_digests = {digest: hashlib.sha256(json.dumps(sorted(names.items()), ensure_ascii=False).encode()).hexdigest()
                      for digest, names in reviewed_scan_names().items()}
    assignments_changed = False
    for resource, row in ordered:
        record = previous.get(resource, {})
        if resource in aliases and resource not in published:
            skipped += 1
            continue
        ending = _MOPS_ETF_ENDED_LINKS.get((row["manager_code"], row["fund_symbol"], row["date"]))
        inception = _MOPS_ETF_INCEPTIONS.get((row["manager_code"], row["fund_symbol"]))
        if resource not in published and (ending or inception and row["date"] < inception[0]):
            evidence = ({"lifecycle_notice_url": ending[0], "fund_delisted_on": ending[1]} if ending else
                        {"lifecycle_notice_url": inception[1], "fund_inception_date": inception[0]})
            previous[resource] = {**record, **evidence, "state": "outside_fund_life"}
            assignments_changed |= previous[resource] != record
            skipped += 1
            continue
        if not args.refresh:
            raw = raw_dir / record["raw_file"] if record.get("raw_file") else None
            retained = raw is not None and raw.is_file()
            if record.get("source_revision_pending"):
                if (record.get("revision_retry_at_utc") or "") <= _now_utc():
                    repair.append((resource,row))
                continue
            version = record.get("parse_version", 0)
            required_version = parse_versions.get(resource, parse_version)
            review_digest = review_digests.get(record.get("sha256"))
            if (retained and record.get("state") in {"ocr_review", "published"} and review_digest
                    and record.get("name_review_sha256") != review_digest and record.get("rows") == published.get(resource)):
                review_keys.add(resource)
                repair.append((resource, row))
                continue
            if retained and (version < identity_version or
                             (record.get("state") in {"parse_pending", "ocr_review", "verified_partial"} and version < required_version)):
                repair.append((resource, row))
                continue
            if retained and record.get("state") == "source_empty":
                skipped += 1
                continue
            if retained and record.get("rows", 0) and published.get(resource, 0) >= record["rows"]:
                skipped += 1
                continue
            if retained and version >= required_version and record.get("state") in {"parse_pending", "ocr_review"}:
                continue
            if (record.get("state") == "download_pending" and record.get("checked_on") == today
                    and (resource not in _MOPS_ETF_ISSUER_REPLACEMENTS or record.get("tested_replacement"))
                    and (resource not in financial_reports or record.get("tested_financial_report"))
                    and (resource not in _MOPS_ETF_EXTENDED_TIMEOUT or record.get("tested_extended_timeout"))):
                continue
        if resource in parse_versions or resource in _MOPS_ETF_ISSUER_REPLACEMENTS or resource in _MOPS_ETF_EXTENDED_TIMEOUT:
            repair.append((resource, row))
            continue
        (current if row["date"] == active_date else historical).append((resource, row))
    # Read recent reports and older funds absent from the latest cohort in the
    # same run. Absence is only a scheduling signal, never a delisting label.
    repair.sort(key=lambda item: 0 if item[0] in parse_versions or item[0] in _MOPS_ETF_ISSUER_REPLACEMENTS
                else 1 if item[1]["fund_symbol"] in {"0080", "0081"} else 2)
    first_inactive = {}
    for resource, row in historical:
        if row["fund_symbol"] not in present_funds:
            first_inactive.setdefault(row["fund_symbol"], resource)
    historical.sort(key=lambda item: 0 if first_inactive.get(item[1]["fund_symbol"]) == item[0]
                    else 1 if item[1]["fund_symbol"] in first_inactive else 2)
    if args.max_dates is not None:
        first = current[: (args.max_dates + 1) // 2] if historical else current
        # Existing published resources using an older validation contract
        # must all be rechecked before the table can keep its published head.
        retained_repairs = [item for item in repair if item[0] in published]
        work = (repair + first + historical + current[len(first):])[:max(args.max_dates, len(retained_repairs))]
        if retained_repairs:
            work = retained_repairs + [item for item in work if item[0] not in published]
    else:
        work = repair + current + historical
    if not work and not args.skip_raw and not args.refresh:
        # Historical corrections can replace a PDF under its unchanged URL.
        # Run lightweight checks only once the ordinary current/repair queue drains.
        probes = []
        for key, row in ordered:
            record = previous.get(key, {})
            identity = record.get("indexed_original") or (None if record.get("alternate_source_url") else record)
            if (record.get("state") not in {"parse_pending", "verified_partial", "download_pending"}
                    or not identity or not identity.get("raw_file") or not identity.get("sha256") or record.get("source_revision_pending")
                    or key in aliases
                    or (record.get("source_revision_probe") or {}).get("checked_on") == today):
                continue
            retained = raw_dir / identity["raw_file"]
            if retained.parent == raw_dir / row["date"] and retained.is_file() and not retained.is_symlink():
                probes.append((key, row, record, retained))
        def check_revision(item):
            key, _, record, retained = item
            try:
                identity = record.get("indexed_original") or record
                return _mops_pdf_revision(spec.url + key, retained, {**identity, "source_revision_probe":record.get("source_revision_probe")}, min(args.timeout, 15))
            except (OSError, ValueError, KeyError, TypeError, OverflowError, subprocess.SubprocessError) as error:
                return {"error": str(error)}
        if probes:
            workers = max(1, min(args.date_workers, len(probes)))
            limit = args.max_dates if args.max_dates is not None else len(probes)
            if time_limit:
                remaining = max(0, time_limit - (time.monotonic() - started))
                limit = min(limit, int(remaining / (min(args.timeout, 15) + 2)) * workers)
            with ThreadPoolExecutor(max_workers=workers) as readers:
                probes = probes[:limit]
                for (key, row, record, _), probe in zip(probes, readers.map(check_revision, probes), strict=True):
                    old_probe = record.get("source_revision_probe") or {}
                    record["source_revision_probe"] = {**(old_probe if "error" in probe else {}), **probe, "checked_on": today}
                    if probe.get("changed"):
                        record["source_revision_pending"] = True
                    if record.get("source_revision_pending"):
                        work.append((key, row))
                    assignments_changed = True
    frames = []
    cached_reviews = {}
    if review_keys:
        matched = collect_parquet(path, lambda scan: scan.filter(pl.col("_resource").is_in(sorted(review_keys)))
                                 .sort("holding_row"))
        for (resource,), frame in matched.group_by("_resource", maintain_order=True):
            digest = previous[resource]["sha256"]
            if (frame.height != previous[resource]["rows"] or frame["_official_response_sha256"].unique().to_list() != [digest]
                    or frame["source_read_method"].unique().to_list() != ["offshore_ruled_scan_two_pass_v1"]):
                continue
            cached_reviews[resource] = (digest, frame.select(pl.exclude("^_.*$")).to_dicts())
    newest_raw_path = None
    revalidated = set()
    attempted = 0
    newly_archived = 0
    repair_checked = 0
    repaired = 0
    partial_updates = partial_rows = 0
    if work:
        batch_size = args.date_workers * 4
        with (ThreadPoolExecutor(max_workers=args.date_workers) as downloads,
              ProcessPoolExecutor(max_workers=args.date_workers, mp_context=get_context("spawn")) as parsers):
            for offset in range(0, len(work), batch_size):
                if attempted and time_limit is not None and time.monotonic() - started >= time_limit:
                    break
                batch = work[offset:offset + batch_size]
                attempted += len(batch)
                ready = []
                for resource, raw, url, observed, stored, error, fetched in downloads.map(fetch, batch):
                    if error:
                        old = previous.get(resource,{})
                        if old.get("source_revision_pending"):
                            # Keep any validated alternative available while the corrected primary is in transit.
                            previous[resource] = {**old, "revision_fetch_error":error,
                                "revision_retry_at_utc":(datetime.fromisoformat(_now_utc())+timedelta(minutes=5)).isoformat()}
                            continue
                        previous[resource] = {**previous.get(resource, {}), "state": "download_pending",
                                              "checked_on": today, "error": error,
                                              "tested_replacement": resource in _MOPS_ETF_ISSUER_REPLACEMENTS,
                                              "tested_financial_report": resource in financial_reports,
                                              "tested_extended_timeout": resource in _MOPS_ETF_EXTENDED_TIMEOUT}
                        continue
                    digest = hashlib.sha256(raw).hexdigest()
                    item = {"sha256": digest, "observed_at_utc": observed, "checked_on": today,
                            "parse_version": parse_versions.get(resource, parse_version)}
                    before = previous.get(resource, {})
                    if probe := before.get("source_revision_probe"):
                        item["source_revision_probe"] = {**probe, "for_sha256": digest, "changed": False}
                    if before.get("source_revision_pending"):
                        indexed = before.get("indexed_original") or before
                        evidence_fields = ("raw_file", "sha256", "observed_at_utc")
                        if indexed.get("sha256") != digest:
                            item["superseded_original"] = {k: indexed[k] for k in evidence_fields}
                        if before.get("alternate_source_url") and before.get("sha256") != digest:
                            item["superseded_alternative"] = {k: before[k] for k in (*evidence_fields, "alternate_source_url")}
                    if stored:
                        item["raw_file"] = str(stored.relative_to(raw_dir))
                        newest_raw_path = newest_raw_path or str(stored)
                        newly_archived += fetched and not previous.get(resource, {}).get("raw_file")
                    replacement = _MOPS_ETF_ISSUER_REPLACEMENTS.get(resource)
                    if (resource in _MOPS_ETF_SWAPPED_2019_Q4 or resource in reassignments) and url != spec.url + resource:
                        item["alternate_source_url"] = url
                        item["original_source_error"] = previous.get(resource, {}).get("original_source_error") or previous.get(resource, {}).get("error")
                    financial_report = financial_reports.get(resource)
                    if url == spec.url + resource:
                        replacement = financial_report = None
                    if replacement or financial_report or url == sitca_url:
                        item["alternate_source_url"] = url
                        item["original_source_error"] = previous.get(resource, {}).get("original_source_error") or previous.get(resource, {}).get("error")
                        if before.get("indexed_original"):
                            item["indexed_original"] = before["indexed_original"]
                        elif before.get("raw_file") and before.get("sha256") != digest and not before.get("alternate_source_url"):
                            item["indexed_original"] = {k: before.get(k) for k in ("raw_file", "sha256", "observed_at_utc")}
                        if url == sitca_url:
                            future = parsers.submit(sitca_holdings, raw, candidates[resource])
                        elif replacement:
                            future = parsers.submit(issuer_parsers[replacement[2]], raw, candidates[resource], replacement[1])
                        else:
                            future = parsers.submit(financial_report[3], raw, candidates[resource])
                    elif resource in cached_reviews and cached_reviews[resource][0] == digest:
                        future = parsers.submit(apply_reviewed_scan_names, cached_reviews[resource][1], digest)
                    else:
                        filing = candidates[resource]
                        if primary_symbol := counter_portfolios.get(resource):
                            # Bind to the primary code actually printed in the
                            # PDF, while retaining the official counter index.
                            item["portfolio_primary_symbol"] = primary_symbol
                            filing = {**filing, "source_counter_symbol": filing["fund_symbol"],
                                      "fund_symbol": primary_symbol}
                        future = parsers.submit(mops_etf_pdf_holdings, raw, filing,
                                                last_session=last_sessions.get(filing["date"]))
                    ready.append((resource, url, item, future))
                for resource, url, item, future in ready:
                    repairing = previous.get(resource, {}).get("state") in {"parse_pending", "ocr_review"}
                    repair_checked += repairing
                    if resource in published and previous.get(resource, {}).get("parse_version", 0) < identity_version:
                        revalidated.add(resource)
                    try:
                        positions = future.result()
                        needs_review = sum(row.get("source_read_method") is not None and row["asset_name"] is None
                                           and not row.get("source_name_blank") for row in positions)
                        if positions:
                            frames.append(_official_report_frame(spec, positions, resource, item["observed_at_utc"], url, item["sha256"]))
                            if item["sha256"] in review_digests:
                                item["name_review_sha256"] = review_digests[item["sha256"]]
                            if resource in review_keys:
                                # A transcription correction of the same raw
                                # filing replaces its working rows; immutable
                                # raw and earlier Parquet generations survive.
                                revalidated.add(resource)
                        complete_financial_report = (resource == CATHAY_HALF_YEAR_FILING_PATH and bool(positions)
                            and all(row.get("source_coverage") == CATHAY_HALF_YEAR_COMPLETE_COVERAGE for row in positions))
                        partial_report = ((resource in financial_reports and url == financial_reports[resource][2] and not complete_financial_report)
                            or any(row.get("source_coverage") in {"reported_top_five_only", "as_reported_before_quarter_end", "holdings_at_least_one_percent"}
                                   for row in positions))
                        state = ("verified_partial" if partial_report else "ocr_review" if needs_review
                                 else "published" if positions else "source_empty")
                        old = previous.get(resource, {})
                        if state == "verified_partial" and (old.get("state"), old.get("sha256"), old.get("rows")) != (state, item["sha256"], len(positions)):
                            partial_updates += 1
                            partial_rows += len(positions)
                        # An explicitly empty corrected filing must retire the old working rows as well.
                        if resource in published and previous.get(resource, {}).get("state") == "verified_partial":
                            revalidated.add(resource)
                        previous[resource] = {**item, "state": state, "rows": len(positions),
                                              "ocr_names_to_review": needs_review}
                        repaired += repairing and state in {"published", "source_empty"}
                    except (ValueError, RuntimeError) as error:
                        from concurrent.futures.process import BrokenProcessPool
                        if isinstance(error, BrokenProcessPool):
                            raise
                        old = previous.get(resource,{})
                        if old.get("state") == "verified_partial" and old.get("rows") == published.get(resource) and old.get("source_revision_pending"):
                            replacement_original = {k:item[k] for k in ("sha256","raw_file","observed_at_utc") if k in item}
                            kept = {**old,"indexed_original":replacement_original,"source_revision_probe":item.get("source_revision_probe"),
                                    "original_source_error":str(error),"source_revision_pending":False}
                            kept["superseded_indexed_original"] = old.get("indexed_original") or {
                                k:old[k] for k in ("sha256","raw_file","observed_at_utc") if k in old}
                            previous[resource] = kept
                        else:
                            previous[resource] = {**item, "state": "parse_pending", "error": str(error)}
    rows = prior
    if revalidated:
        from stockagent.data.partitioned_parquet import ParquetSource
        previous_source = ParquetSource(path)
        kept = previous_source.scan().filter(~pl.col("_resource").is_in(sorted(revalidated))).collect()
        validated = pl.concat([kept, *frames], how="diagonal_relaxed")
        write_working_parquet(path, validated, before_commit=previous_source.verify)
        rows = validated.height
    elif frames:
        rows = _write_parquet_merged(path, pl.concat(frames, how="diagonal_relaxed"), refresh=False)
    written_resources = {frame["_resource"][0] for frame in frames}
    for alias, primary in aliases.items():
        primary_record = previous.get(primary, {})
        primary_state = primary_record.get("state")
        has_rows = primary in published or primary in written_resources
        if alias not in published and (primary_state == "source_empty" or primary_state == "published" and has_rows):
            old = previous.get(alias, {})
            updated = {**old, "state": "shared_fund", "portfolio_resource": primary,
                       "portfolio_sha256": primary_record["sha256"]}
            previous[alias] = updated
            assignments_changed |= updated != old
    # Keep issuer and MOPS publications at their original grain. The link adds
    # usable positions without copying rows or claiming a complete MOPS report.
    issuer_gaps = {key: row for key, row in candidates.items() if row["manager_code"] == "A00005"
                   and previous.get(key, {}).get("state") in {"parse_pending", "verified_partial"}}
    issuer_pointer = root / "yuanta_passive_etf_daily_holdings.parquet.source.json"
    reference_inputs = sorted((key, row["fund_symbol"], row["date"], previous[key].get("sha256"),
                               previous[key].get("parse_version", 0)) for key, row in issuer_gaps.items())
    issuer_generation = (hashlib.sha256(issuer_pointer.read_bytes() + json.dumps(reference_inputs).encode()).hexdigest()
                         if issuer_pointer.is_file() and issuer_gaps else None)
    retained_references = sum(bool(previous[key].get("issuer_portfolio_reference")) for key in issuer_gaps)
    if issuer_generation and (issuer_generation != checkpoint.get("issuer_reference_generation")
                              or retained_references != checkpoint.get("issuer_referenced_filings")):
        try:
            references = _yuanta_quarter_portfolio_references(root, issuer_gaps)
        except (ValueError, OSError, RuntimeError, pl.exceptions.PolarsError):
            issuer_generation = None  # Recheck when the daily source and calendar can both be read.
        else:
            for key in issuer_gaps:
                if key in references:
                    previous[key]["issuer_portfolio_reference"] = references[key]
                else:
                    previous[key].pop("issuer_portfolio_reference", None)
        assignments_changed = True
    issuer_references = [previous[key]["issuer_portfolio_reference"] for key in issuer_gaps
                         if previous[key].get("issuer_portfolio_reference")]
    accepted = sum(previous.get(key, {}).get("state") in {"published", "source_empty", "shared_fund"}
                   for key in candidates)
    excluded = sum(previous.get(key, {}).get("state") == "outside_fund_life" for key in candidates)
    parser_gaps = sum(previous.get(key, {}).get("state") in {"parse_pending", "ocr_review"}
                      for key in candidates if key not in aliases)
    repair_queue = sum(previous.get(key, {}).get("state") in {"parse_pending", "ocr_review"}
                       and previous[key].get("parse_version", 0) < parse_versions.get(key, parse_version)
                       for key in candidates if key not in aliases)
    partial = sum(previous.get(key, {}).get("state") == "verified_partial" for key in candidates if key not in aliases)
    alias_gaps = sum(previous.get(key, {}).get("state") not in {"published", "source_empty", "shared_fund", "outside_fund_life"}
                     for key in aliases)
    download_gaps = len(candidates) - accepted - excluded - parser_gaps - alias_gaps - partial
    source_not_found = sum(previous.get(key, {}).get("state") == "download_pending"
                           and (previous[key].get("error") or "").startswith("404 Client Error:")
                           for key in candidates if key not in aliases)
    complete = indexes_ready and bool(candidates) and accepted + excluded == len(candidates)
    scans = [previous.get(key, {}) for key, row in candidates.items() if row["fund_symbol"] in {"0080", "0081"}]
    vector_receipt = previous.get(vector_filing_path, {})
    cathay_receipt = previous.get(CATHAY_HALF_YEAR_FILING_PATH, {})
    if not args.skip_raw and (attempted or assignments_changed or checkpoint.get("financial_statement_review_version") != 1
                              or not state_path.with_suffix(".progress.json").exists()):
        parse_samples = _report_state(state_path.with_suffix(".progress.json")).get("recent_parse_rounds", [])
        if repair_checked or partial_updates:
            parse_samples = [*parse_samples[-4:], {"observed_at_utc": _now_utc(), "attempted": attempted,
                "accepted": repaired, "partial_updated": partial_updates, "partial_rows": partial_rows,
                "elapsed_seconds": round(time.monotonic() - started, 3)}]
        progress = {"indexed": len(candidates), "parse_pending": parser_gaps, "published": accepted,
                    "incorrect_performance_files": sum(r.get("state") == "parse_pending" and r.get("error","").startswith(
                        "MOPS index supplied a fund performance comparison") for r in previous.values()),
                    "incorrect_fund_or_period_files": sum(r.get("state") == "parse_pending" and r.get("error","").startswith(
                        "PDF fund or period does not match") for r in previous.values()),
                    "download_pending": download_gaps, "source_not_found": source_not_found,
                    "shared_fund_pending": alias_gaps, "outside_fund_life": excluded,
                    "parse_retry_ready": repair_queue, "recent_parse_rounds": parse_samples,
                    "scans_total": len(scans), "scans_with_weights": sum(bool(r.get("rows")) for r in scans),
                    "scans_names_to_review": sum(r.get("ocr_names_to_review", 0) for r in scans),
                    "verified_partial": partial, "financial_statement_review_version": 1, "issuer_reference_generation": issuer_generation,
                    "issuer_referenced_filings": len(issuer_references),
                    "issuer_referenced_positions": sum(item["rows"] for item in issuer_references),
                    "00658L_2018_q2_official_positions": cathay_receipt.get("rows", 0),
                    "00658L_2018_q2_named_fund_verified": cathay_receipt.get("state") == "published"
                        and cathay_receipt.get("parse_version", 0) >= 15,
                    "00667_2017_q1_ocr": {"pages_total": vector_page_count,
                                        "pages_verified": vector_page_count if vector_receipt.get("state") == "published" else 0,
                                        "rows": vector_receipt.get("rows", 0)},
                    "coverage_complete": complete}
        _write_json(state_path, {"filings": previous, **progress})
        _record_etf_progress(state_path, progress, rows, started=started,
                             advanced=newly_archived, attempted=attempted)
    return DownloadResult(spec.name, "ok" if rows > prior and complete else "up_to_date" if complete else "backfill_pending",
                          rows, str(path) if rows else None, raw_path=newest_raw_path,
                          message=(f"indexed={len(candidates)}; published={accepted}; parse_pending={parser_gaps}; "
                                   f"download_pending={download_gaps}; shared_fund_pending={alias_gaps}"),
                          requested_dates=attempted, fetched_dates=len(frames), skipped_dates=skipped,
                          missing_dates_after=len(candidates) - accepted - excluded, coverage_complete=complete)


def _yuanta_portfolio_windows(root: Path, days: list[date]) -> tuple[dict[str, tuple[date, date | None]], list[str]]:
    """Build each fund's request interval from issuer identity and evidenced operating dates."""
    from stockagent.data.tw_current_trading_universe import load_recorded_universe, receipt_path

    records = None
    for day in days:
        receipt = receipt_path(day.isoformat())
        if receipt.is_file():
            fingerprint = json.loads(receipt.read_bytes())["fingerprint"]
            records = load_recorded_universe(day.isoformat(), expected_fingerprint=fingerprint)["records"]
            break
    if records is None:
        raise ValueError("No recorded official trading registry")
    master = root / "twse_etf_fund_basic.parquet"
    disclosed = collect_parquet(master, lambda scan: scan.filter(
        pl.col("基金中文名稱").str.starts_with("元大") & pl.col("基金類型").str.contains("指數股票型")
    ).select("基金代號", "成立日期", "上市日期").unique())
    starts = {}
    for symbol, inception, listing in disclosed.iter_rows():
        dates = [_parse_roc_compact_date(str(value)) for value in (inception, listing)
                 if re.fullmatch(r"\d{6,7}", str(value))]
        if dates:
            starts[symbol] = min(*dates, starts.get(symbol, date.max))
    by_market = {"twse": set(disclosed.get_column("基金代號")), "tpex": set()}
    for index in OFFICIAL_ETF_FILING_INDEXES:
        index_path = root / f"{index.name}.parquet"
        if source_exists(index_path):
            funds = collect_parquet(index_path, lambda scan: scan.filter(
                (pl.col("manager_code") == "A00005") & ~pl.col("fund_name").str.contains("主動")
            ).select("market", "fund_symbol").unique())
            for market, symbol in funds.iter_rows():
                by_market[market].add(symbol)
    windows = {}
    for record in records:
        market, symbol = record["market"], record["symbol"]
        if record["security_type"] == "etf" and (symbol in by_market.get(market, ()) or
                market == "tpex" and "元大" in record["name"] and not symbol.endswith("A")):
            windows[symbol] = (min(starts.get(symbol, date.max), date.fromisoformat(record["listing_date"])), None)
    # A missing current registry entry alone cannot define a last trading day.
    # Keep the last day actually quoted, including halted days inside the range.
    missing_bounds = []
    for market, column in (("twse", "證券代號"), ("tpex", "代號")):
        retired = by_market[market] - windows.keys()
        if not retired:
            continue
        quoted = collect_parquet(root / f"{market}_daily_ohlcv.parquet", lambda scan: scan.filter(
            pl.col(column).is_in(sorted(retired))
        ).group_by(column).agg(pl.col("date").min().alias("first"), pl.col("date").max().alias("last")))
        for symbol, first, last in quoted.iter_rows():
            windows[symbol] = (min(starts.get(symbol, date.max), date.fromisoformat(first)), date.fromisoformat(last))
        missing_bounds.extend(retired - windows.keys())
    return windows, sorted(missing_bounds)


def _yuanta_cooldown_seconds(response: requests.Response, now: datetime, fallback: float) -> float:
    restart = (response.headers.get("Retry-After") or "").strip()
    if restart.isascii() and restart.isdecimal():
        return int(restart)
    if restart:
        try:
            resume_at = parsedate_to_datetime(restart)
            if resume_at.tzinfo is None:
                resume_at = resume_at.replace(tzinfo=timezone.utc)
            return max(0.0, (resume_at - now).total_seconds())
        except (TypeError, ValueError, OverflowError):
            pass
    return fallback


def _yuanta_worker_limit(max_workers: int, previous: dict) -> int:
    last_limit = int(previous.get("active_worker_limit") or max_workers)
    last_limit = min(max_workers, last_limit)
    sent = int(previous.get("start_slots") or 0)
    if sent < last_limit:
        return last_limit
    ratio = int(previous.get("read_timeouts") or 0) / sent
    if ratio >= 0.50:
        return max(min(4, max_workers), last_limit // 2)
    if ratio <= 0.10:
        return min(max_workers, last_limit + max(1, last_limit // 4))
    return last_limit


def _yuanta_historical_order(work: list[tuple[date, str]]):
    """Keep a stalled span from taking every slot in a historical round."""
    edges = [(len(work) * i) // 4 for i in range(5)]
    spans = [work[left:right] for left, right in zip(edges, edges[1:])]
    for group in zip_longest(spans[3][::-1], spans[0], spans[2][::-1], spans[1]):
        yield from (pair for pair in group if pair is not None)


def _yuanta_provisional_retry_at(observed: str) -> datetime:
    """Check an early empty only at the next source release watch window."""
    taipei = timezone(timedelta(hours=8))
    checked = datetime.fromisoformat(observed).astimezone(taipei)
    # PCFs commonly appear around midnight. Underlying or futures files can
    # lag, so recheck still-empty keys before trading and after the session.
    for hour, minute in ((8, 30), (16, 0), (22, 0)):
        boundary = checked.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if boundary > checked:
            return boundary
    return checked.replace(hour=8, minute=30, second=0, microsecond=0) + timedelta(days=1)


def _download_etf_issuer_holdings(spec: DatasetSpec, args: argparse.Namespace, root: Path) -> DownloadResult:
    from downloader.tw_research_official_reports import yuanta_etf_holdings
    from stockagent.live.market_status import tw_stock_day_decision

    started = time.monotonic()
    time_limit = getattr(args, "max_background_seconds", None)
    stage_only = getattr(args, "prepare_issuer_responses", False)
    stop_file = getattr(args, "preparation_stop_file", None)
    spool_dir = os.environ.get("STOCKAGENT_YUANTA_ETF_RESPONSE_SPOOL")
    spool = None
    if spool_dir and not args.refresh:
        from downloader.yuanta_response_spool import YuantaResponseSpool
        spool = YuantaResponseSpool(Path(spool_dir))
    if stage_only and (spool is None or not args.skip_raw):
        raise ValueError("source preparation needs the shared spool and a read-only working table")
    prepared = spool.keys() if spool else {}
    path = root / f"{spec.name}.parquet"
    state_path = root / "state" / f"{spec.name}.json"
    checkpoint = _report_state(state_path)
    state = checkpoint.get("announcements", {})
    failures = checkpoint.get("failures", {})
    timestamp = _now_utc()
    now = datetime.fromisoformat(timestamp)
    cooldown_until = checkpoint.get("cooldown_until_utc") or ""
    prior = _read_existing_row_count(path)
    published = {}
    source_link = path.with_suffix(".parquet.source.json")
    head = hashlib.sha256(source_link.read_bytes()).hexdigest() if source_link.is_file() else None
    if prior and not args.refresh:
        if head is not None and head == checkpoint.get("working_head_sha256") and prior == checkpoint.get("working_rows"):
            published = {key: record["rows"] for key, record in state.items() if record["rows"]}
        else:
            counts = collect_parquet(path, lambda scan: scan.group_by("_resource").len())
            published = dict(counts.iter_rows())
    first, end = _historical_bounds(spec, args)
    today = date.fromisoformat(_snapshot_as_of_date())
    last = min(end, today - timedelta(days=1))
    while last > first and tw_stock_day_decision(last, parquet_root=root).status == "closed":
        last -= timedelta(days=1)
    calendar, _ = _validated_taiex_session_dates(root, first, last)
    if end >= today and tw_stock_day_decision(today, parquet_root=root).status in {"actual_open", "scheduled_open"}:
        calendar.add(today)
    days = sorted(calendar, reverse=True)
    # The issuer cohort comes from a current official registry even when an
    # operator explicitly narrows the announcement dates for repair.
    funds, missing_bounds = _yuanta_portfolio_windows(root, [today - timedelta(days=i) for i in range(8)])
    if not days or not funds:
        raise ValueError("Missing verified trade-day calendar or official Yuanta fund list")
    latest = days[0]
    fund_listing = sorted(funds.items())
    scope = [(day, symbol) for day in days for symbol, (first_day, last_day) in fund_listing
             if first_day <= day and (last_day is None or day <= last_day)]
    work = []
    skipped = previous_pending = 0
    for day, symbol in scope:
        key = f"{day}.{symbol}"
        if stage_only and (day >= latest or key in prepared):
            continue
        previous = state.get(key, {})
        retained = previous and Path(previous["raw_path"]).is_file()
        confirmed = retained and (previous["rows"] > 0 and published.get(key, 0) >= previous["rows"])
        provisional_wait = False
        if retained and previous["rows"] == 0:
            observed = previous["observed_at_utc"]
            last_check = date.fromisoformat(observed_taipei_day(observed))
            confirmed = last_check > day
            provisional_wait = last_check == day and _yuanta_provisional_retry_at(observed) > now
        if not args.refresh and (confirmed or provisional_wait):
            skipped += 1
            previous_pending += provisional_wait
        else:
            if not stage_only and key in prepared:
                work.append((day, symbol))
                continue
            failure = failures.get(key)
            if not args.refresh and (cooldown_until > timestamp or failure == today.isoformat()
                    or isinstance(failure, dict) and failure["retry_at_utc"] > timestamp):
                continue
            work.append((day, symbol))
    limiter = _tw_public_request_limiter(spec.url)
    stop_dispatch = threading.Event()
    worker_limit = _yuanta_worker_limit(args.date_workers, checkpoint.get("latest_round_transport") or {})
    monthly_raw_files = {}
    monthly_raw_lock = threading.Lock()

    def retained_for_key(key):
        month = key[:7]
        with monthly_raw_lock:
            if month not in monthly_raw_files:
                grouped = {}
                for path in (root / "raw" / spec.name / month).glob("*.json"):
                    parts = path.name.rsplit(".", 2)
                    if len(parts) == 3:
                        grouped.setdefault(parts[0], []).append(path)
                monthly_raw_files[month] = grouped
            return monthly_raw_files[month].get(key, ())

    def fetch(pair):
        day, symbol = pair
        key = f"{day}.{symbol}"
        params = {"APIType": "ETFAPI", "CompanyName": "YUANTAFUNDS", "DeviceId": "null", "FuncId": "PCF/Daily",
                  "AppName": "ETF", "Device": "3", "Platform": "ETF", "PageName": f"/product/detail/{symbol}/ratio",
                  "ticker": symbol, "date": day.strftime("%Y%m%d")}
        try:
            previous = state.get(key, {})
            provisional = previous and previous["rows"] == 0 and observed_taipei_day(previous["observed_at_utc"]) <= day.isoformat()
            parse = lambda raw: yuanta_etf_holdings(raw, symbol, day)
            options = dict(params=params, suffix=".json", reuse_empty=day < latest and not provisional, cancel_event=stop_dispatch)
            if spool is not None and day < latest:
                url = requests.Request("GET", spec.url, params=params).prepare().url
                with spool.claim(key):
                    source = spool.load(key, url)
                    if source is not None:
                        observed, digest, count, raw = source
                        try:
                            records = parse(raw)
                            if len(records) != count:
                                raise ValueError("Yuanta prepared response position count differs")
                        except (ValueError, TypeError, KeyError):
                            spool.quarantine(key)
                            source = None
                    if source is not None:
                        stored = None if stage_only else _write_immutable_raw(raw, root / "raw" / spec.name / key[:7],
                            spec.name, ".json", stem=f"{key}.{digest[:24]}")
                        result = (records, observed, url, digest, str(stored) if stored else None)
                    else:
                        def save(raw, observed, official_url, digest, records, reused):
                            if official_url != url:
                                raise ValueError("Yuanta official response URL differs from the requested date and fund")
                            if reused and previous.get("raw_sha256") == digest and previous.get("observed_at_utc"):
                                observed = previous["observed_at_utc"]
                            spool.save(key, observed, url, digest, len(records), raw)
                        result = _fetch_official_report(spec, args, root, key, parse, on_verified_response=save,
                                                       retained_paths=retained_for_key(key), **options)
            else:
                result = _fetch_official_report(spec, args, root, key, parse, **options)
            return key, result, None, None
        except RateLimitWaitCancelled:
            return key, None, None, None
        except (OSError, ValueError, TypeError, KeyError, RuntimeError, requests.RequestException) as error:
            response = getattr(error, "response", None)
            cooldown = None
            if response is not None and (response.status_code in {429, 503} or _response_is_tw_public_security_block(response)):
                stop_dispatch.set()
                fallback = TW_PUBLIC_WAF_COOLDOWN_SECONDS if _response_is_tw_public_security_block(response) else 60.0
                cooldown = _yuanta_cooldown_seconds(response, datetime.now(timezone.utc), fallback)
                limiter.defer(cooldown)
            return key, None, f"{key}: {error}", cooldown

    frames, errors = [], []
    newly_confirmed = []
    network_candidates = 0
    confirmed_empty = pending = attempted = cancelled = 0
    retry_attempted = 0
    newest_raw_path = None
    dispatch_started = time.monotonic()
    grants_before = limiter.grant_activity()["grants_total"]
    projection_at = 0.0
    def project_preparation(completed):
        nonlocal projection_at
        elapsed = time.monotonic() - dispatch_started
        slots = limiter.grant_activity()["grants_total"] - grants_before
        _write_json(spool.directory / "progress.json", {"contract":"yuanta_response_preparation_v1", "observed_at_utc":_now_utc(),
            "state":"drained" if completed else "preparing", "prepared_keys":spool.count(),
            "remaining_to_prepare":max(0, len(work) - attempted + len(errors) + cancelled),
            "start_slots":slots, "elapsed_seconds":round(elapsed,3), "failures":len(errors),
            "stopped_for_commit":stop_file is not None and stop_file.exists()})
        projection_at = time.monotonic()
    if stage_only:
        project_preparation(False)
    with ThreadPoolExecutor(max_workers=worker_limit) as executor:
        current = deque(pair for pair in work if pair[0] == latest)
        fresh, retry, prepared_work = deque(), deque(), deque()
        for day, symbol in _yuanta_historical_order([pair for pair in work if pair[0] != latest]):
            key = f"{day}.{symbol}"
            (prepared_work if key in prepared else retry if key in failures else fresh).append((day, symbol))
        active = {}
        retry_limit = max(1, min(4, worker_limit // 4))
        retry_inflight = 0

        def fill_slots():
            nonlocal attempted, retry_attempted, retry_inflight, network_candidates
            if stage_only and stop_file is not None and stop_file.exists():
                stop_dispatch.set()
            while len(active) < worker_limit and not stop_dispatch.is_set():
                use_retry = bool(not current and not prepared_work and retry and retry_inflight < retry_limit)
                queue = current or prepared_work or (retry if use_retry else fresh)
                if not queue:
                    break
                if queue is not prepared_work:
                    if args.max_dates is not None and network_candidates >= args.max_dates:
                        break
                    network_candidates += 1
                active[executor.submit(fetch, queue.popleft())] = use_retry
                attempted += 1
                if use_retry:
                    retry_attempted += 1
                    retry_inflight += 1

        fill_slots()
        consecutive_errors = 0
        while active:
            done, _ = wait(active, return_when=FIRST_COMPLETED)
            for future in done:
                retry_inflight -= active.pop(future)
                key, result, error, cooldown = future.result()
                if error:
                    errors.append(error)
                    prev_failure = failures.get(key)
                    attempts = int(prev_failure.get("attempts", 0)) + 1 if isinstance(prev_failure, dict) else 1
                    now = datetime.fromisoformat(_now_utc())
                    delay = cooldown if cooldown is not None else min(3600, 300 * 2 ** min(attempts - 1, 4))
                    retry_at = now + timedelta(seconds=delay)
                    failures[key] = {"retry_at_utc": retry_at.isoformat(), "attempts": attempts}
                    if cooldown is not None:
                        cooldown_until = max(cooldown_until, retry_at.isoformat())
                    consecutive_errors += 1
                    continue
                if result is None:
                    cancelled += 1
                    continue
                consecutive_errors = 0
                failures.pop(key, None)
                records, observed, url, digest, raw_path = result
                if stage_only:
                    confirmed_empty += not records
                    continue
                if raw_path:
                    newest_raw_path = newest_raw_path or raw_path
                    state[key] = {"rows": len(records), "raw_path": raw_path, "raw_sha256": digest, "observed_at_utc": observed}
                    if spool:
                        newly_confirmed.append((key, digest))
                if records:
                    frames.append(_official_report_frame(spec, records, key, observed, url, digest).with_columns(
                        pl.col("quantity", "source_qty", "holding_weight_pct").cast(pl.Decimal(38, 10)),
                        pl.col("quantity_unit", "contract_month", "source_package_uploaded_at_taipei", "fund_name").cast(pl.String),
                    ))
                else:
                    confirmed_empty += 1
                    pending += key.startswith(today.isoformat())
            if (consecutive_errors < max(20, worker_limit) and not stop_dispatch.is_set() and cooldown_until <= _now_utc()
                    and (time_limit is None or time.monotonic() - started < time_limit)):
                fill_slots()
            if stage_only and time.monotonic() - projection_at >= 20:
                project_preparation(False)
    dispatched = limiter.grant_activity()["grants_total"] - grants_before
    dispatch_seconds = time.monotonic() - dispatch_started
    if stage_only:
        project_preparation(True)
        return DownloadResult(spec.name, "prepared_responses", 0, None, fetched_dates=dispatched, failed_dates=len(errors))
    remaining = len(scope) - skipped - attempted + len(errors) + cancelled + pending + previous_pending
    if frames:
        new = pl.concat(frames)
        if prior and not args.refresh and not any(resource in published for resource in new["_resource"].unique()):
            from stockagent.data.working_parquet import append_working_parquet
            append_working_parquet(path, new)
            rows = prior + new.height
        else:
            rows = _write_parquet_merged(path, new, refresh=False)
    else:
        rows = prior
    cohort_changed = (len(scope) != checkpoint.get("scheduled") or len(funds) != checkpoint.get("funds")
                      or missing_bounds != checkpoint.get("funds_without_verified_dates"))
    if not args.skip_raw and (attempted or cohort_changed or not state_path.with_suffix(".progress.json").exists()):
        progress = {"scheduled": len(scope), "queried": len(scope) - remaining, "remaining": remaining,
                    "empty_results_this_run": confirmed_empty, "latest_planned_announcement": latest.isoformat(),
                    "historical_only_funds": sum(end is not None for _, end in funds.values()),
                    "funds_without_verified_dates": missing_bounds,
                    "funds": len(funds), "failed_waiting_retry": sum(key in failures for day, symbol in scope
                                                                    for key in (f"{day}.{symbol}",)),
                    "cooldown_until_utc": cooldown_until or None,
                    "latest_round_transport": {"start_slots": dispatched, "dispatch_seconds": round(dispatch_seconds, 3),
                        "active_worker_limit": worker_limit,
                        "retry_attempts": retry_attempted,
                        "read_timeouts": sum("timed out" in error.lower() or "wall timeout" in error.lower() for error in errors),
                        "cancelled_before_send": cancelled, "local_requests_per_second": 1 / limiter.interval_seconds
                        if limiter.interval_seconds else None}}
        head = hashlib.sha256(source_link.read_bytes()).hexdigest() if source_link.is_file() else None
        _write_json(state_path, {"announcements": state, "failures": failures,
                                 "working_head_sha256": head, "working_rows": rows, **progress})
        advanced = attempted - len(errors) - cancelled - pending
        _record_etf_progress(state_path, progress, rows, started=started, advanced=advanced, attempted=attempted - cancelled)
    if spool and not args.skip_raw:
        acknowledged = [(k, sha) for k, sha in prepared.items() if k not in failures and state.get(k, {}).get("raw_sha256") == sha
                        and Path(state[k]["raw_path"]).is_file() and (not state[k]["rows"] or published.get(k, 0) == state[k]["rows"])]
        if acknowledged or newly_confirmed:
            spool.acknowledge(acknowledged + newly_confirmed)
            _write_json(spool.directory / "accepted.json", {"observed_at_utc":_now_utc(),
                        "prepared_keys":spool.count(), "working_rows":rows, "working_head_sha256":head})
    return DownloadResult(spec.name, "failed" if attempted and len(errors) == attempted else "backfill_pending" if remaining or missing_bounds else
                          "ok" if rows > prior else "up_to_date", rows, str(path) if rows else None,
                          message=f"funds={len(funds)}; remaining={remaining}" + (" | " + " | ".join(errors) if errors else ""),
                          raw_path=newest_raw_path, requested_dates=attempted, fetched_dates=len(frames) if rows > prior else 0,
                          skipped_dates=skipped, empty_dates=confirmed_empty, failed_dates=len(errors),
                          missing_dates_after=remaining, coverage_complete=not remaining and not missing_bounds and bool(rows))


def _parse_roc_delisted_date(value: Any) -> str | None:
    text = (
        _strip_html(value)
        .replace("年", "/")
        .replace("月", "/")
        .replace("日", "")
        .replace("-", "/")
    )
    return _roc_date_to_iso(text)


def _twse_delisted_frame(payload: Any) -> pl.DataFrame:
    if not isinstance(payload, list):
        return pl.DataFrame()
    records: list[dict[str, str]] = []
    for row in payload:
        if not isinstance(row, dict):
            continue
        delisted_date = _parse_roc_delisted_date(row.get("DelistingDate", ""))
        if delisted_date:
            records.append(
                {
                    DATE_COLUMN: delisted_date,
                    "market": "twse",
                    "symbol": _strip_html(row.get("Code", "")),
                    "company_name": _strip_html(row.get("Company", "")),
                    "delisting_reason": "",
                }
            )
    return (
        pl.DataFrame(records, schema={key: pl.Utf8 for key in records[0]})
        if records
        else pl.DataFrame()
    )


def _tpex_delisted_frame(payload: Any) -> pl.DataFrame:
    if not isinstance(payload, dict) or str(payload.get("stat", "")).lower() != "ok":
        return pl.DataFrame()
    tables = payload.get("tables")
    if not isinstance(tables, list) or not tables or not isinstance(tables[0], dict):
        return pl.DataFrame()
    table = tables[0]
    fields, rows = table.get("fields"), table.get("data")
    if not isinstance(fields, list) or not isinstance(rows, list):
        return pl.DataFrame()
    names = _make_unique([str(value) for value in fields])
    records: list[dict[str, str]] = []
    for row in rows:
        if not isinstance(row, list):
            continue
        record = {
            name: _strip_html(row[idx]) if idx < len(row) else ""
            for idx, name in enumerate(names)
        }
        delisted_date = _parse_roc_delisted_date(record.get("終止上櫃日期", ""))
        if delisted_date:
            records.append(
                {
                    DATE_COLUMN: delisted_date,
                    "market": "tpex",
                    "symbol": record.get("股票代號", ""),
                    "company_name": record.get("公司名稱", ""),
                    "delisting_reason": record.get("終止上櫃原因", ""),
                }
            )
    return (
        pl.DataFrame(records, schema={key: pl.Utf8 for key in records[0]})
        if records
        else pl.DataFrame()
    )


def _download_delisted_history(
    spec: DatasetSpec,
    args: argparse.Namespace,
    output_dir: Path,
) -> DownloadResult:
    assert spec.url is not None
    parquet_path = output_dir / f"{spec.name}.parquet"
    configured_start = _parse_date(spec.start_date or "2000-01-01")
    start = (
        configured_start
        if args.start_date == "earliest"
        else max(configured_start, _parse_date(args.start_date))
    )
    end = _parse_date(resolve_end_date(args.end_date))
    if _canonical_mode(args.mode) == "daily" and not args.refresh:
        latest = _latest_existing_date(parquet_path)
        if latest is not None:
            start = max(configured_start, latest - timedelta(days=31))
    if start > end:
        return DownloadResult(
            spec.name,
            "up_to_date",
            _read_existing_row_count(parquet_path),
            str(parquet_path),
        )

    market = "twse" if spec.name.startswith("twse_") else "tpex"
    requests_to_make: list[tuple[str, dict[str, str], str]] = []
    if market == "twse":
        requests_to_make.append((spec.url, {}, "twse_delisted_companies"))
    else:
        for year in range(start.year, end.year + 1):
            requests_to_make.append(
                (
                    spec.url,
                    {"response": "json", "date": str(year), "cate": "1"},
                    str(year),
                )
            )

    frames: list[pl.DataFrame] = []
    raw_path: Path | None = None
    fetched_at = _now_utc()
    for url, params, raw_stem in requests_to_make:
        response = _http_get(
            url,
            params=params,
            timeout=args.timeout,
            verify_ssl=bool(args.verify_ssl),
            retries=int(args.retries),
            retry_backoff=float(args.retry_backoff),
        )
        if not args.skip_raw:
            raw_path = _write_raw(
                response.content,
                output_dir / "raw" / spec.name,
                spec.name,
                ".json",
                stem=raw_stem,
            )
        frame = (
            _twse_delisted_frame(response.json())
            if market == "twse"
            else _tpex_delisted_frame(response.json())
        )
        if not frame.is_empty():
            frame = frame.filter(
                pl.col(DATE_COLUMN).str.to_date().is_between(start, end)
            )
            if not frame.is_empty():
                frames.append(
                    _append_common_columns(
                        frame, spec, fetched_at=fetched_at, url=response.url
                    )
                )
        if args.sleep:
            time.sleep(max(0.0, float(args.sleep)))

    if not frames:
        return DownloadResult(
            spec.name,
            "no_new_rows",
            _read_existing_row_count(parquet_path),
            str(parquet_path) if source_exists(parquet_path) else None,
            raw_path=str(raw_path) if raw_path else None,
        )
    incoming = pl.concat(frames, how="diagonal_relaxed")
    rows = _write_parquet_merged(
        parquet_path,
        incoming,
        refresh=bool(args.refresh) or _canonical_mode(args.mode) == "rebuild",
    )
    return DownloadResult(
        spec.name,
        "ok",
        rows,
        str(parquet_path),
        raw_path=str(raw_path) if raw_path else None,
        fetched_dates=len(requests_to_make),
    )


def _suffix_from_url(url: str, content_type: str) -> str:
    suffix = Path(urlparse(url).path).suffix
    if suffix:
        return suffix
    content_type = content_type.lower()
    if "json" in content_type:
        return ".json"
    if "csv" in content_type:
        return ".csv"
    if "xml" in content_type:
        return ".xml"
    if "zip" in content_type:
        return ".zip"
    return ".bin"


_DATED_GOV_ROW_KEYS = {
    "sitca_domestic_fund_nav": (
        DATE_COLUMN, "會員代號", "基金統編", "基金代號", "幣別", "受益憑證代號",
    ),
    "tdcc_offshore_fund_market_by_category": (DATE_COLUMN, "基金類別"),
}


def _dated_gov_observations(
    spec: DatasetSpec, frame: pl.DataFrame, *, record_without_nav=None
) -> pl.DataFrame:
    """Keep the issuer's observation clock separate from our receipt time."""
    if spec.name == "sitca_domestic_fund_nav":
        period = pl.col("日期").cast(pl.String).str.strip_chars().str.to_date("%Y%m%d", strict=False)
    else:
        month = pl.col("年月").cast(pl.String).str.strip_chars()
        period = (month + pl.lit("01")).str.to_date("%Y%m%d", strict=False).dt.month_end()
    frame = frame.with_columns(period.dt.to_string("%Y-%m-%d").alias(DATE_COLUMN))
    keys = _DATED_GOV_ROW_KEYS[spec.name]

    def empty(key):
        return pl.col(key).cast(pl.String).str.strip_chars().fill_null("") == ""

    if spec.name == "sitca_domestic_fund_nav":
        # SITCA may list a class that has not published a valuation or a
        # certificate code. An explicit dash in *all* three measures is not
        # an NAV observation. Preserve these exact source rows in a separate
        # receipt; never fill a missing code or treat zero as unavailable.
        certificate = "受益憑證代號"
        without_nav = (empty(certificate) & ~pl.any_horizontal(empty(k) for k in keys if k != certificate)
                       & pl.all_horizontal(pl.col(k).cast(pl.String).str.strip_chars().fill_null("") == "-"
                                           for k in ("基金淨值", "漲跌", "漲跌幅")))
        excluded = frame.filter(without_nav)
        if excluded.height:
            if record_without_nav is None:
                raise ValueError(f"{spec.name} explicit rows without NAV require a source receipt")
            frame = frame.filter(~without_nav)
            record_without_nav(excluded)
            if frame.is_empty():
                raise ValueError(f"{spec.name} published no identified NAV observations")
    if frame.select(pl.any_horizontal(
        empty(key) for key in keys
    ).any()).item():
        raise ValueError(f"{spec.name} has a missing natural key or invalid source period")
    if frame.select(pl.struct(keys).n_unique()).item() != frame.height:
        raise ValueError(f"{spec.name} repeats a source observation key")
    return frame


def _record_sitca_without_nav(output_dir: Path, spec: DatasetSpec, frame: pl.DataFrame) -> int:
    # Repeated deliveries of the same immutable body retain one receipt, not
    # a recurring synthetic value/history row. Original capture times stay in
    # the raw-owner receipts. The source date and original row remain exact.
    fields = [col for col in frame.columns if not col.startswith("_")]
    for (digest,), group in frame.partition_by("_payload_sha256", as_dict=True).items():
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise ValueError("missing raw payload identity for SITCA rows without NAV")
        path = output_dir / "metadata" / "sitca_nav_nonobservations" / (digest + ".json")
        _write_json(path, {"contract": "sitca_nav_source_nonobservations_v1", "dataset": spec.name,
            "payload_sha256": digest, "state": "source_has_no_nav_observation",
            "row_count": group.height, "rows": group.select(fields).to_dicts()}, preserve_if_equal=True)
    return frame.height


def _store_dated_gov_observations(path: Path, spec: DatasetSpec, incoming: pl.DataFrame) -> int:
    """Append observations and revisions. Skip unchanged overlap and recurring history."""
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data.working_parquet import append_working_parquet

    if not source_exists(path):
        return _write_parquet_merged(path, incoming, refresh=False)
    keys = _DATED_GOV_ROW_KEYS[spec.name]
    values = [column for column in incoming.columns if not column.startswith("_")]
    periods = incoming.get_column(DATE_COLUMN).unique().to_list()
    with ParquetSource(path) as history:
        column_order = history.schema.names
        existing_columns = set(column_order)
        if not set(keys).issubset(existing_columns):
            raise ValueError(f"{spec.name} has an incompatible retained observation key")
        available_values = [column for column in values if column in existing_columns]
        newest = (
            pl.scan_parquet(history.members, hive_partitioning=False)
            .filter(pl.col(DATE_COLUMN).is_in(periods))
            .select(*available_values, "_downloaded_at_utc")
            .sort("_downloaded_at_utc", maintain_order=True)
            .unique(subset=keys, keep="last")
            .drop("_downloaded_at_utc")
            .collect()
        )
        if set(values) == set(available_values):
            delta = incoming.join(newest, on=values, how="anti", nulls_equal=True, maintain_order="left")
        else:
            delta = incoming
        if delta.is_empty():
            return history.rows
    if existing_columns != set(incoming.columns):
        return _write_parquet_merged(path, delta, refresh=False)
    updated = append_working_parquet(path, delta.select(column_order), source_identity={
        "provider": spec.source, "contract": "data_gov_dated_observations_v1",
        "dataset": spec.name, "period_column": DATE_COLUMN, "observation_key": list(keys),
    })
    return ParquetSource(updated).rows


def _download_data_gov(
    spec: DatasetSpec, args: argparse.Namespace, output_dir: Path
) -> DownloadResult:
    assert spec.data_gov_id is not None
    metadata_url = DATA_GOV_DATASET_API.format(dataset_id=quote(str(spec.data_gov_id)))
    metadata_response = _http_get(
        metadata_url,
        timeout=args.timeout,
        verify_ssl=bool(args.verify_ssl),
        retries=int(args.retries),
        retry_backoff=float(args.retry_backoff),
    )
    catalog = metadata_response.json()
    metadata = catalog.get("result") if isinstance(catalog, dict) else None
    if not isinstance(metadata, dict) or (spec.data_gov_id == "6053" and str(metadata.get("datasetId")) != "6053"):
        return DownloadResult(spec.name, "failed", 0, None, message=f"invalid catalog record for dataset {spec.data_gov_id}")
    if spec.name in _DATED_GOV_ROW_KEYS and str(metadata.get("license")) != "1":
        return DownloadResult(spec.name, "failed", 0, None,
                              message="the registered Government Open Data License could not be verified")
    distributions = metadata.get("distribution") or []
    if not isinstance(distributions, list) or not distributions:
        return DownloadResult(
            spec.name,
            "failed",
            0,
            None,
            message=f"data.gov.tw dataset has no downloadable distribution: {spec.data_gov_id}",
        )

    frames: list[pl.DataFrame] = []
    raw_path: Path | None = None
    messages: list[str] = []
    for idx, distribution in enumerate(distributions):
        if not isinstance(distribution, dict):
            continue
        url = distribution.get("resourceDownloadUrl") or distribution.get(
            "resourceAPIUrl"
        )
        if not url:
            continue
        resource_format = str(distribution.get("resourceFormat") or "")
        resource_name = str(
            distribution.get("resourceDescription") or f"resource_{idx}"
        )
        try:
            response = _http_get(
                str(url),
                timeout=args.timeout,
                verify_ssl=bool(args.verify_ssl),
                retries=int(args.retries),
                retry_backoff=float(args.retry_backoff),
            )
            fetched_at = _now_utc()
            digest = hashlib.sha256(response.content).hexdigest()
            if not args.skip_raw:
                raw_path = _write_immutable_raw(
                    response.content,
                    output_dir / "raw" / spec.name,
                    spec.name,
                    _suffix_from_url(
                        str(url), response.headers.get("content-type", "")
                    ),
                    stem=f"{idx}.{digest[:16]}",
                )
            if spec.data_gov_id == "6053":
                validate_customs_trade_monthly(response.content)
            frame = _parse_resource_bytes(response.content, url=str(url), resource_format=resource_format)
        except Exception as exc:
            messages.append(f"{idx}:{exc}")
            continue
        if frame.is_empty():
            continue
        frames.append(
            _append_common_columns(
                frame,
                spec,
                fetched_at=fetched_at,
                url=str(url),
                as_of_date=_snapshot_as_of_date(),
                resource=resource_name or f"resource_{idx}",
            ).with_columns(
                pl.lit(spec.data_gov_id).alias("_data_gov_id"),
                pl.lit(str(metadata.get("title") or "")).alias("_data_gov_title"),
                pl.lit(digest).alias("_payload_sha256"),
            )
        )

    _write_json(output_dir / "metadata" / f"{spec.name}.json", metadata)
    if not frames:
        return DownloadResult(
            spec.name,
            "failed" if messages else "empty",
            _read_existing_row_count(output_dir / f"{spec.name}.parquet"),
            str(output_dir / f"{spec.name}.parquet")
            if path_exists(output_dir / f"{spec.name}.parquet")
            else None,
            message="; ".join(messages) if messages else None,
            raw_path=str(raw_path) if raw_path else None,
        )

    if messages:
        parquet_path = output_dir / f"{spec.name}.parquet"
        return DownloadResult(
            spec.name,
            "failed",
            _read_existing_row_count(parquet_path),
            str(parquet_path) if source_exists(parquet_path) else None,
            message="; ".join(messages),
            raw_path=str(raw_path) if raw_path else None,
        )

    incoming = pl.concat(frames, how="diagonal_relaxed")
    parquet_path = output_dir / f"{spec.name}.parquet"
    without_nav_count = 0

    def record_without_nav(frame):
        nonlocal without_nav_count
        without_nav_count = _record_sitca_without_nav(output_dir, spec, frame)

    if spec.name in _DATED_GOV_ROW_KEYS:
        incoming = _dated_gov_observations(spec, incoming,
            record_without_nav=record_without_nav if spec.name == "sitca_domestic_fund_nav" else None)
        rows = _store_dated_gov_observations(parquet_path, spec, incoming)
    else:
        rows = _write_parquet_merged(parquet_path, incoming, refresh=False)
    return DownloadResult(
        spec.name,
        "ok",
        rows,
        str(parquet_path),
        message=(f"{without_nav_count} source rows explicitly contain no NAV observation; see source receipt"
                 if without_nav_count else None),
        raw_path=str(raw_path) if raw_path else None,
    )


def _catalog_get(url: str, args: argparse.Namespace) -> requests.Response:
    return _http_get(
        url,
        timeout=int(args.timeout),
        verify_ssl=bool(args.verify_ssl),
        retries=int(args.retries),
        retry_backoff=float(args.retry_backoff),
    )


def _load_catalog_state(path: Path) -> dict[str, Any]:
    if not source_is_file(path):
        return {"schema_version": 1, "datasets": {}}
    state = json.loads(path.read_text(encoding="utf-8"))
    if state.get("schema_version") != 1 or not isinstance(state.get("datasets"), dict):
        raise ValueError(f"invalid catalog state: {path}")
    return state


def _catalog_recheck_due(item: dict[str, Any], update_marker: Any, args: argparse.Namespace) -> bool:
    if bool(args.refresh) or args.mode == "rebuild":
        return True
    if not item.get("complete") or item.get("update_marker") != update_marker:
        return True
    # Daily runs only fetch missing or catalog-marked changed resources.
    # A same-marker correction requires an explicit --refresh audit.
    return False


def _catalog_resource_refresh_due(
    item: dict[str, Any], update_marker: Any, args: argparse.Namespace
) -> bool:
    """Keep already archived resources during a partially failed item retry."""
    if bool(args.refresh) or args.mode == "rebuild":
        return True
    if item.get("update_marker") != update_marker:
        return True
    if not item.get("complete"):
        return False
    return _catalog_recheck_due(item, update_marker, args)


def _catalog_existing_raw(
    item: dict[str, Any], output_dir: Path, *, verify_digest: bool = False
) -> bool:
    relative = item.get("raw_path")
    digest = item.get("sha256")
    if not isinstance(relative, str) or not isinstance(digest, str):
        return False
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        return False
    raw_root = (output_dir / "raw").resolve()
    path = (output_dir / relative).resolve()
    if not path.is_relative_to(raw_root) or not source_is_file(path) or path.stat().st_size <= 0:
        return False
    return not verify_digest or _file_sha256(path) == digest


def _catalog_save_raw(
    raw: bytes,
    output_dir: Path,
    spec: DatasetSpec,
    dataset_id: str,
    resource_id: str,
    *,
    suffix: str,
    label: str,
    source_url: str,
) -> dict[str, Any]:
    if not raw:
        raise ValueError(f"empty source resource: {source_url}")
    digest = hashlib.sha256(raw).hexdigest()
    raw_dir = output_dir / "raw" / spec.name / dataset_id
    path = _write_immutable_raw(
        raw,
        raw_dir,
        spec.name,
        suffix,
        stem=f"{resource_id}.{digest}",
    )
    return {
        "resource_id": resource_id,
        "label": label,
        "source_url": source_url,
        "raw_path": str(path.relative_to(output_dir)),
        "sha256": digest,
        "size_bytes": len(raw),
        "first_observed_at_utc": _now_utc(),
        "value_vintage_basis": "current_official_export_at_first_observation",
        "publication_date_basis": "not_proven_by_export",
    }


def _write_catalog_inventory(
    spec: DatasetSpec, state: dict[str, Any], output_dir: Path
) -> Path:
    rows: list[dict[str, Any]] = []
    for dataset_id, item in sorted(state["datasets"].items()):
        for resource_id, resource in sorted(item.get("resources", {}).items()):
            rows.append({
                "dataset_id": dataset_id,
                "dataset_name": str(item.get("name") or ""),
                "resource_id": resource_id,
                "resource_label": str(resource.get("label") or ""),
                "catalog_update_marker": str(item.get("update_marker") or ""),
                "source_rows": item.get("row_count"),
                "raw_path": str(resource.get("raw_path") or ""),
                "sha256": str(resource.get("sha256") or ""),
                "size_bytes": int(resource.get("size_bytes") or 0),
                "first_observed_at_utc": str(resource.get("first_observed_at_utc") or ""),
                "value_vintage_basis": str(resource.get("value_vintage_basis") or ""),
                "publication_date_basis": str(resource.get("publication_date_basis") or ""),
            })
    path = output_dir / f"{spec.name}.parquet"
    if rows:
        from stockagent.data.working_parquet import write_working_parquet
        write_working_parquet(path,pl.DataFrame(rows))
    return path


def _gcis_catalog_entries(raw: bytes) -> list[dict[str, str]]:
    soup = BeautifulSoup(raw, "html.parser")
    entries: dict[str, dict[str, str]] = {}
    for li in soup.find_all("li"):
        link = li.find("a", href=re.compile(r"/od/detail"))
        if link is None:
            continue
        match = re.search(r"[?&]oid=([0-9A-F-]{36})", str(link.get("href", "")), re.I)
        if match is None:
            continue
        updated = li.select_one("span.date")
        oid = match.group(1).upper()
        entries[oid] = {
            "id": oid,
            "name": link.get_text(" ", strip=True),
            "updated": updated.get_text(" ", strip=True) if updated else "",
        }
    if len(entries) < 100:
        raise ValueError(f"GCIS catalog is unexpectedly short: {len(entries)} entries")
    return list(entries.values())


def _gcis_detail_resources(raw: bytes) -> list[dict[str, str]]:
    soup = BeautifulSoup(raw, "html.parser")
    resources: dict[str, dict[str, str]] = {}
    for link in soup.find_all("a", onclick=True):
        match = re.search(r"/od/file\?oid=([0-9A-F-]{36})", str(link["onclick"]), re.I)
        if match is None:
            continue
        oid = match.group(1).upper()
        row = link.find_parent("tr")
        label = row.get_text(" ", strip=True) if row is not None else oid
        resources[oid] = {"id": oid, "label": label}
    return list(resources.values())


def _download_gcis_catalog(
    spec: DatasetSpec, args: argparse.Namespace, output_dir: Path
) -> DownloadResult:
    response = _catalog_get(GCIS_CATALOG_URL, args)
    entries = _gcis_catalog_entries(response.content)
    state_path = output_dir / "state" / f"{spec.name}.json"
    state = _load_catalog_state(state_path)
    if state.get("catalog_entry_count") != len(entries):
        state["catalog_entry_count"] = len(entries)
        _write_json(state_path, state)
    downloaded = skipped = 0
    errors: list[str] = []
    for index, entry in enumerate(entries, 1):
        dataset_id = entry["id"]
        previous = state["datasets"].get(dataset_id, {})
        if not _catalog_recheck_due(previous, entry["updated"], args) and all(
            _catalog_existing_raw(resource, output_dir, verify_digest=args.mode == "repair")
            for resource in previous.get("resources", {}).values()
        ):
            skipped += 1
            continue
        item = {**previous, "name": entry["name"], "resources": dict(previous.get("resources", {}))}
        refresh_existing = _catalog_resource_refresh_due(previous, entry["updated"], args)
        item["update_marker"] = entry["updated"]
        try:
            detail = _catalog_get(GCIS_DETAIL_URL.format(oid=dataset_id), args)
            resources = _gcis_detail_resources(detail.content)
            for resource in resources:
                resource_id = resource["id"]
                existing = item["resources"].get(resource_id)
                if not refresh_existing and existing is not None and _catalog_existing_raw(
                    existing, output_dir, verify_digest=args.mode == "repair"
                ):
                    continue
                source_url = GCIS_FILE_URL.format(oid=resource_id)
                payload = _catalog_get(source_url, args)
                if payload.content.lstrip().lower().startswith((b"<html", b"<!doctype html")):
                    raise ValueError(f"GCIS returned HTML instead of CSV: {source_url}")
                receipt = _catalog_save_raw(
                    payload.content, output_dir, spec, dataset_id, resource_id,
                    suffix=".csv", label=resource["label"], source_url=source_url,
                )
                old = item["resources"].get(resource_id)
                if old is None or old.get("sha256") != receipt["sha256"]:
                    item["resources"][resource_id] = receipt
                    _append_jsonl(output_dir / "metadata" / f"{spec.name}_versions.jsonl", {
                        "dataset_id": dataset_id, "dataset_name": entry["name"], **receipt,
                    })
                    downloaded += 1
                    state["datasets"][dataset_id] = item
                    _write_json(state_path, state)
            item.update({
                "update_marker": entry["updated"], "checked_on": _snapshot_as_of_date(),
                "complete": True,
            })
            item.pop("last_error", None)
        except Exception as exc:
            item["complete"] = False
            item["last_error"] = f"{type(exc).__name__}:{exc}"
            errors.append(f"{dataset_id}:{item['last_error']}")
        state["datasets"][dataset_id] = item
        _write_json(state_path, state)
        if index % 25 == 0:
            print(f"[tw-public:gcis] checked={index}/{len(entries)} new_versions={downloaded} errors={len(errors)}", flush=True)
    if skipped != len(entries) or not state.get("last_catalog_check_utc"):
        state["last_catalog_check_utc"] = _now_utc()
        _write_json(state_path, state)
    inventory = _write_catalog_inventory(spec, state, output_dir)
    status = "incomplete" if errors else ("ok" if downloaded else "up_to_date")
    return DownloadResult(
        spec.name, status,
        sum(len(item.get("resources", {})) for item in state["datasets"].values()),
        str(inventory) if source_is_file(inventory) else None,
        message=f"catalog_entries={len(entries)} new_versions={downloaded} skipped={skipped} errors={len(errors)}" +
                ("; " + "; ".join(errors[:5]) if errors else ""),
        fetched_dates=downloaded,
        skipped_dates=skipped,
        failed_dates=len(errors),
    )


def _download_fsc_catalog(
    spec: DatasetSpec, args: argparse.Namespace, output_dir: Path
) -> DownloadResult:
    response = _catalog_get(FSC_CATALOG_URL, args)
    entries = response.json()
    if not isinstance(entries, list) or len(entries) < 50:
        raise ValueError("FSC dataset catalog is missing or unexpectedly short")
    state_path = output_dir / "state" / f"{spec.name}.json"
    state = _load_catalog_state(state_path)
    if state.get("catalog_entry_count") != len(entries):
        state["catalog_entry_count"] = len(entries)
        _write_json(state_path, state)
    downloaded = skipped = 0
    errors: list[str] = []
    for index, entry in enumerate(entries, 1):
        if not isinstance(entry, dict) or not entry.get("id"):
            errors.append(f"invalid FSC catalog entry at {index}")
            continue
        dataset_id = str(entry["id"])
        if not re.fullmatch(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", dataset_id):
            errors.append(f"invalid FSC dataset id at {index}")
            continue
        previous = state["datasets"].get(dataset_id, {})
        row_count = entry.get("row_count")
        if not _catalog_recheck_due(previous, row_count, args) and all(
            _catalog_existing_raw(resource, output_dir, verify_digest=args.mode == "repair")
            for resource in previous.get("resources", {}).values()
        ):
            skipped += 1
            continue
        item = {**previous, "name": str(entry.get("name") or ""),
                "identifier": entry.get("identifier"), "row_count": row_count,
                "resources": dict(previous.get("resources", {}))}
        try:
            if row_count is not None and int(row_count) > 0:
                identifier = str(entry.get("identifier") or dataset_id)
                source_url = FSC_EXPORT_URL.format(identifier=quote(identifier, safe=""))
                payload = _catalog_get(source_url, args)
                decoded, _encoding = _decode_bytes(payload.content)
                preview = list(islice(csv.reader(io.StringIO(decoded)), 2))
                if len(preview) < 2 or not preview[0] or not preview[1]:
                    raise ValueError(f"FSC export is not a nonempty CSV: {source_url}")
                receipt = _catalog_save_raw(
                    payload.content, output_dir, spec, dataset_id, dataset_id,
                    suffix=".csv", label=item["name"], source_url=source_url,
                )
                old = item["resources"].get(dataset_id)
                if old is None or old.get("sha256") != receipt["sha256"]:
                    item["resources"][dataset_id] = receipt
                    _append_jsonl(output_dir / "metadata" / f"{spec.name}_versions.jsonl", {
                        "dataset_id": dataset_id, "dataset_name": item["name"],
                        "source_rows": row_count, **receipt,
                    })
                    downloaded += 1
            item.update({
                "update_marker": row_count, "checked_on": _snapshot_as_of_date(),
                "complete": True,
            })
            item.pop("last_error", None)
        except Exception as exc:
            item["complete"] = False
            item["last_error"] = f"{type(exc).__name__}:{exc}"
            errors.append(f"{dataset_id}:{item['last_error']}")
        state["datasets"][dataset_id] = item
        _write_json(state_path, state)
        if index % 25 == 0:
            print(f"[tw-public:fsc] checked={index}/{len(entries)} new_versions={downloaded} errors={len(errors)}", flush=True)
    if skipped != len(entries) or not state.get("last_catalog_check_utc"):
        state["last_catalog_check_utc"] = _now_utc()
        _write_json(state_path, state)
    inventory = _write_catalog_inventory(spec, state, output_dir)
    status = "incomplete" if errors else ("ok" if downloaded else "up_to_date")
    return DownloadResult(
        spec.name, status,
        len(state["datasets"]),
        str(inventory) if source_is_file(inventory) else None,
        message=f"catalog_entries={len(entries)} new_versions={downloaded} skipped={skipped} errors={len(errors)}" +
                ("; " + "; ".join(errors[:5]) if errors else ""),
        fetched_dates=downloaded,
        skipped_dates=skipped,
        failed_dates=len(errors),
    )


def _download_dataset_dispatch(
    spec: DatasetSpec, args: argparse.Namespace, output_dir: Path
) -> DownloadResult:
    try:
        if spec.kind == "historical_json_table":
            return _download_historical(spec, args, output_dir)
        if spec.kind == "delisted_history":
            return _download_delisted_history(spec, args, output_dir)
        if spec.kind == "snapshot_url":
            return _download_snapshot_url(spec, args, output_dir)
        if spec.kind == "monthly_rank":
            return _download_recurring_ranks(spec, args, output_dir)
        if spec.kind == "settlement_default":
            return _download_settlement_defaults(spec, args, output_dir)
        if spec.kind in {"tpex_monthly_rank", "etf_quarterly_holdings", "etf_filing_index"}:
            return _download_official_report_periods(spec, args, output_dir)
        if spec.kind == "etf_filing_holdings":
            return _download_etf_pdf_holdings(spec, args, output_dir)
        if spec.kind == "etf_issuer_holdings":
            return _download_etf_issuer_holdings(spec, args, output_dir)
        if spec.kind == "data_gov":
            return _download_data_gov(spec, args, output_dir)
        if spec.kind == "gcis_catalog":
            return _download_gcis_catalog(spec, args, output_dir)
        if spec.kind == "fsc_catalog":
            return _download_fsc_catalog(spec, args, output_dir)
        return DownloadResult(
            spec.name, "unsupported", 0, None, message=f"kind={spec.kind}"
        )
    except Exception as exc:
        return DownloadResult(spec.name, "failed", 0, None, message=str(exc))


def _emit_dataset_operation_timing(spec, args, result, timing) -> None:
    """Report a native call without changing data/result identities or work units."""
    registered = EXTENDED_DATASETS.get(spec.name) == spec
    supported = spec.kind in {
        "historical_json_table", "delisted_history", "snapshot_url",
        "data_gov", "gcis_catalog", "fsc_catalog",
    }
    policy = {key: getattr(args, key, None) for key in (
        "mode", "start_date", "end_date", "include_weekends", "max_dates",
        "refresh", "empty_recheck_days", "daily_overlap_days", "date_workers",
        "workers", "timeout", "verify_ssl", "retries", "retry_backoff",
        "skip_raw", "sleep", "resume", "require_taiex_session_calendar",
        "same_session_rule_date", "flush_every_dates", "request_interval",
    )}
    policy_bytes = json.dumps(policy, sort_keys=True, ensure_ascii=False,
                             allow_nan=False, default=str).encode()
    spec_bytes = json.dumps(asdict(spec), sort_keys=True, ensure_ascii=False,
                           allow_nan=False).encode()
    completed = isinstance(result, DownloadResult)
    status = result.status if completed else None
    result_matches_request = completed and result.dataset == spec.name
    counts = {key: getattr(result, key, None) for key in (
        "rows", "requested_dates", "fetched_dates", "skipped_dates",
        "empty_dates", "failed_dates", "missing_dates_before", "missing_dates_after",
        "source_unavailable_dates",
    )}
    record = {
        "contract": OPERATION_TIMING_CONTRACT, "observed_at_utc": _now_utc(),
        "dataset": spec.name, "dataset_kind": spec.kind,
        "dataset_spec_sha256": hashlib.sha256(spec_bytes).hexdigest(),
        "request_policy_sha256": hashlib.sha256(policy_bytes).hexdigest(),
        "request_policy_fields": sorted(policy),
        "configuration_is_resolved_request_range": False,
        "source_endpoint_id": f"tw-public:{spec.name}" if registered else None,
        "source_binding_eligible": (registered and supported and result_matches_request
                                    and status != "unsupported" and timing.get("invalid_clock") is False),
        "producer_pid": os.getpid(), "producer_thread_id": threading.get_ident(),
        "status": status, "outcome": "returned" if completed else "raised",
        "returned_dataset": result.dataset if completed else None,
        "result_dataset_matches_request": result_matches_request,
        "operation_timing": timing,
        # Existing total rows can include cache hits and retained history. They
        # are observations, never an invented completed-work denominator.
        "reported_work": {key: value if type(value) is int and value >= 0 else None
                          for key, value in counts.items()},
        "invalid_reported_work_fields": sorted(key for key, value in counts.items()
                                              if value is not None and (type(value) is not int or value < 0)),
        "work_units_denominator": None,
        "clock_is_source_publication_time": False,
        "acquisition_completeness_verified": False, "live_readiness_verified": False,
    }
    line = OPERATION_TIMING_PREFIX + json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n"
    with _OPERATION_LOG_LOCK:
        sys.stdout.write(line)
        sys.stdout.flush()


def download_dataset(
    spec: DatasetSpec, args: argparse.Namespace, output_dir: Path
) -> DownloadResult:
    """Keep the canonical dispatch result and emit an invocation-local body clock.

    Queueing before this call, the timing log, parent reports and later audits
    are outside this boundary. Observation failures cannot change the result or
    suppress an exception from the native dispatch.
    """
    try:
        clock = OperationTiming()
    except Exception:
        clock = None
    result = None
    try:
        result = _download_dataset_dispatch(spec, args, output_dir)
        return result
    finally:
        if clock is not None:
            try:
                timing = clock.snapshot("native_dataset_dispatch_excludes_executor_queue_timing_log_parent_reports_and_later_audits")
                timing["started_monotonic_ns"] = clock.started_ns
                _emit_dataset_operation_timing(spec, args, result, timing)
            except Exception:
                # Loss of telemetry remains a coverage gap, never a different
                # download outcome or a replacement for the native exception.
                pass


def _select_specs(tokens: list[str]) -> list[DatasetSpec]:
    normalized_tokens: set[str] = set()
    for token in tokens:
        for part in str(token).split(","):
            value = part.strip().lower()
            if value:
                normalized_tokens.add(value)
    if "all-extended" in normalized_tokens:
        return list(EXTENDED_DATASETS.values())
    if not normalized_tokens or "all" in normalized_tokens:
        return list(DEFAULT_DATASETS.values())

    selected: list[DatasetSpec] = []
    # Only exact names opt into evidence reports. They never delay a broad
    # default/calendar/model source update or start a historical backfill.
    selected.extend(spec for name, spec in TWSE_ODDLOT_PROOF_SPECS.items() if name in normalized_tokens)
    normalized_tokens -= TWSE_ODDLOT_PROOF_SPECS.keys()
    for spec in EXTENDED_DATASETS.values():
        labels = {
            spec.name.lower(),
            spec.source.lower(),
            *[tag.lower() for tag in spec.tags],
        }
        if labels & normalized_tokens:
            selected.append(spec)
    unknown = sorted(
        token
        for token in normalized_tokens
        if not any(
            token
            in {
                spec.name.lower(),
                spec.source.lower(),
                *[tag.lower() for tag in spec.tags],
            }
            for spec in EXTENDED_DATASETS.values()
        )
    )
    if unknown:
        raise ValueError(f"Unknown dataset/tag/source: {', '.join(unknown)}")
    return selected


def _print_dataset_list(specs: list[DatasetSpec]) -> None:
    for spec in specs:
        labels = ",".join(spec.tags)
        origin = spec.url or (
            f"data.gov.tw dataset {spec.data_gov_id}"
            if spec.data_gov_id
            else spec.url_template or ""
        )
        print(f"{spec.name}\t{spec.kind}\t{spec.source}\t{labels}\t{origin}")


def _require_daily_close_publication(
    specs: list[DatasetSpec],
    args: argparse.Namespace,
    output_dir: Path,
    phase_one_results: list[DownloadResult],
) -> None:
    if not bool(getattr(args, "require_daily_close_publication", False)):
        return
    if args.mode != "daily":
        raise ValueError(
            "--require-daily-close-publication is valid only in daily mode"
        )

    required_names = {"twse_daily_ohlcv", "tpex_daily_ohlcv"}
    selected_names = {spec.name for spec in specs}
    missing_specs = sorted(required_names - selected_names)
    if missing_specs:
        raise ValueError(
            "--require-daily-close-publication requires datasets: "
            + ", ".join(missing_specs)
        )

    requested = _parse_date(resolve_end_date(args.end_date))
    try:
        sessions, _ = _validated_taiex_session_dates(
            output_dir,
            requested,
            requested,
        )
    except Exception as exc:
        raise RuntimeError(
            f"daily close publication pending for {requested}: "
            f"TAIEX session calendar is not published through the requested date"
        ) from exc
    if requested not in sessions:
        print(
            f"[tw-public] requested date {requested} is not an official TAIEX "
            "session; no same-day close publication is required",
            flush=True,
        )
        return

    results_by_name = {row.dataset: row for row in phase_one_results}
    pending: list[str] = []
    for name in sorted(required_names):
        result = results_by_name.get(name)
        latest = _latest_existing_date(output_dir / f"{name}.parquet")
        if (
            result is None
            or result.status in {"failed", "incomplete", "unsupported"}
            or latest is None
            or latest < requested
        ):
            pending.append(f"{name}={latest or 'missing'}")
    if pending:
        raise RuntimeError(
            f"daily close publication pending for {requested}: " + ", ".join(pending)
        )
    print(
        f"[tw-public] daily close publication ready date={requested} "
        "sources=twse_daily_ohlcv,tpex_daily_ohlcv",
        flush=True,
    )


def _run_selected_downloads(
    specs: list[DatasetSpec],
    args: argparse.Namespace,
    output_dir: Path,
) -> list[DownloadResult]:
    superseded_results: list[DownloadResult] = []
    if getattr(args, "mode", None) == "daily":
        selected_names = {spec.name for spec in specs}
        active_specs: list[DatasetSpec] = []
        for spec in specs:
            replacement = DAILY_SUPERSEDED_DATASETS.get(spec.name)
            if replacement and replacement in selected_names:
                path = output_dir / f"{spec.name}.parquet"
                superseded_results.append(
                    DownloadResult(
                        dataset=spec.name,
                        status="up_to_date",
                        rows=_read_existing_row_count(path),
                        output_path=str(path) if source_is_file(path) else None,
                        message=(
                            f"daily refresh uses maintained equivalent dataset "
                            f"{replacement}"
                        ),
                    )
                )
                print(
                    f"[tw-public] daily skip superseded dataset={spec.name} "
                    f"replacement={replacement}",
                    flush=True,
                )
                continue
            active_specs.append(spec)
        specs = active_specs

    dependent = [spec for spec in specs if spec.name in TPEX_SESSION_DEPENDENT_DATASETS]

    def run_batch(batch: list[DatasetSpec], description: str) -> list[DownloadResult]:
        if not batch:
            return []
        return run_parallel_tasks(
            batch,
            lambda spec: download_dataset(spec, args, output_dir),
            max_workers=args.workers,
            desc=description,
            unit="dataset",
            on_error=lambda spec, exc: DownloadResult(
                spec.name,
                "failed",
                0,
                None,
                message=str(exc),
            ),
        )

    if not dependent:
        return superseded_results + run_batch(specs, "download:tw_public")

    # The three TPEx feature histories use validated official OHLCV sessions as
    # their calendar. Complete every independent historical source first so a
    # same-run tpex_daily_ohlcv baseline is fully audited before dependents plan
    # or issue any requests. Snapshot feeds remain parallel in phase two.
    phase_one = [
        spec
        for spec in specs
        if spec.kind == "historical_json_table"
        and spec.name not in TPEX_SESSION_DEPENDENT_DATASETS
    ]
    phase_one_names = {spec.name for spec in phase_one}
    phase_two = [spec for spec in specs if spec.name not in phase_one_names]
    phase_one_results = run_batch(phase_one, "download:tw_public:calendar")
    _require_daily_close_publication(
        specs,
        args,
        output_dir,
        phase_one_results,
    )
    return (
        superseded_results
        + phase_one_results
        + run_batch(
            phase_two,
            "download:tw_public:dependent",
        )
    )


def main() -> None:
    args = parse_args()
    requested_mode = args.mode
    args.mode = _canonical_mode(args.mode)
    if args.daily_overlap_days < 1:
        raise ValueError("--daily-overlap-days must be >= 1")
    if args.empty_recheck_days < 0:
        raise ValueError("--empty-recheck-days must be >= 0")
    request_interval = _configure_tw_public_rate_limiter(args.request_interval)
    print(
        f"[tw-public] {describe_rate_limit('tw_public', request_interval)}", flush=True
    )
    specs = _select_specs(args.datasets)
    selected_names = {spec.name for spec in specs}
    if args.same_session_rule_date:
        allowed_same_session = {
            "twse_day_trade_eligibility",
            "tpex_day_trade_eligibility",
        }
        if args.mode != "daily":
            raise ValueError("--same-session-rule-date requires --mode daily")
        if not selected_names or not selected_names <= allowed_same_session:
            raise ValueError(
                "--same-session-rule-date may select only day-trade eligibility datasets"
            )
    allowed_failure_names = {
        str(name).strip().lower()
        for name in args.allow_failed_datasets
        if str(name).strip()
    }
    unknown_allowed_failures = sorted(allowed_failure_names - selected_names)
    if unknown_allowed_failures:
        raise ValueError(
            "--allow-failed-datasets contains unselected or unknown datasets: "
            + ", ".join(unknown_allowed_failures)
        )
    if args.mode == "list":
        _print_dataset_list(specs)
        return

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    metadata_dir = (
        Path(args.run_metadata_dir) if args.run_metadata_dir is not None else output_dir
    )
    if args.write_run_metadata:
        metadata_dir.mkdir(parents=True, exist_ok=True)
        _write_json(
            metadata_dir / "dataset_manifest.json",
            [asdict(spec) for spec in specs],
            preserve_if_equal=True,
        )

    results = _run_selected_downloads(specs, args, output_dir)
    results.sort(key=lambda row: row.dataset)
    if args.write_run_metadata:
        _write_csv_report(metadata_dir / "download_report.csv", results)

    failed_statuses = {"failed", "incomplete", "unsupported"}
    historical_names = {
        spec.name for spec in specs if spec.kind == "historical_json_table"
    }
    historical_results = [row for row in results if row.dataset in historical_names]
    source_unavailable_by_dataset = {
        row.dataset: {
            "confirmed_dates": row.source_unavailable_dates,
            "known_ranges": [
                {
                    "start": range_start.isoformat(),
                    "end": range_end.isoformat(),
                    "reason": reason,
                }
                for range_start, range_end, reason in (
                    TPEX_KNOWN_SOURCE_UNAVAILABLE_RANGES.get(row.dataset, ())
                )
            ],
        }
        for row in historical_results
        if row.dataset in TPEX_KNOWN_SOURCE_UNAVAILABLE_RANGES
    }
    resolved_end_date = resolve_end_date(args.end_date)
    publication_lag_results = [
        row
        for row in results
        if (
            bool(args.allow_daily_publication_lag)
            and args.mode == "daily"
            and row.dataset in DAILY_CLOSE_OPTIONAL_DATASETS
            and row.status in failed_statuses
            and int(row.failed_dates) == 1
            and int(row.missing_dates_after) == 1
            and resolved_end_date in str(row.message)
            and _confirmed_daily_publication_lag(row.message)
        )
    ]
    publication_lag_names = {row.dataset for row in publication_lag_results}
    blocking_failures = [
        row
        for row in results
        if row.status in failed_statuses
        and row.dataset not in publication_lag_names
        and row.dataset not in allowed_failure_names
    ]
    capacity_deferrals = [row.dataset for row in blocking_failures
                          if row.message == SourceWorkingCapacityDeferred.REASON]
    allowed_failures = [
        row
        for row in results
        if row.status in failed_statuses and row.dataset in allowed_failure_names
    ]
    summary = {
        "schema_version": 3,
        "generated_at_utc": _now_utc(),
        "mode": args.mode,
        "requested_mode": requested_mode,
        "start_date": args.start_date,
        "end_date": resolved_end_date,
        "output_dir": str(output_dir),
        "run_metadata_dir": str(metadata_dir),
        "request_interval_seconds": request_interval,
        "configured_requests_per_second": 1.0 / request_interval
        if request_interval > 0
        else None,
        "rate_limit_scope": "host-global per provider across threads and subprocesses",
        "rate_limit_basis": provider_rate_limit("tw_public").basis,
        "require_taiex_session_calendar": bool(
            getattr(args, "require_taiex_session_calendar", False)
        ),
        "dataset_count": len(results),
        "ok_count": sum(row.status == "ok" for row in results),
        "up_to_date_count": sum(row.status == "up_to_date" for row in results),
        "failed_count": sum(row.status in failed_statuses for row in results),
        "blocking_failed_count": len(blocking_failures),
        'working_capacity_deferred_datasets': sorted(capacity_deferrals),
        "allowed_failed_count": len(allowed_failures),
        "allowed_failed_datasets": sorted(row.dataset for row in allowed_failures),
        "configured_allowed_failed_datasets": sorted(allowed_failure_names),
        "publication_lag_count": len(publication_lag_results),
        "publication_lag_datasets": sorted(publication_lag_names),
        "daily_close_ready": bool(args.mode == "daily" and not blocking_failures),
        "incomplete_count": sum(row.status == "incomplete" for row in results),
        "empty_count": sum(
            row.status in {"empty", "no_new_rows", "no_distribution"} for row in results
        ),
        "historical_dataset_count": len(historical_results),
        "coverage_complete": (
            all(row.coverage_complete is True for row in historical_results)
            if historical_results
            else None
        ),
        "requested_dates": sum(row.requested_dates for row in results),
        "fetched_dates": sum(row.fetched_dates for row in results),
        "confirmed_empty_dates": sum(row.empty_dates for row in results),
        "source_unavailable_dates": sum(
            row.source_unavailable_dates for row in historical_results
        ),
        "source_unavailable_by_dataset": source_unavailable_by_dataset,
        "failed_dates": sum(row.failed_dates for row in results),
        "missing_dates_after": sum(row.missing_dates_after for row in results),
        "rows_total": sum(row.rows for row in results),
    }
    if args.write_run_metadata:
        if (selected_names == {spec.name for spec in RESEARCH_PLATFORM_DATASETS}
                or selected_names == {spec.name for spec in OFFICIAL_RESEARCH_REPORTS}):
            archive_research_report(metadata_dir, output_dir, summary["generated_at_utc"])
        _write_json(metadata_dir / "download_summary.json", summary)
        print(
            f"[tw-public] download_report.csv -> {metadata_dir / 'download_report.csv'}"
        )
        print(
            f"[tw-public] download_summary.json -> "
            f"{metadata_dir / 'download_summary.json'}"
        )
    else:
        print(
            "[tw-public] directory-level run metadata preserved by parent workflow",
            flush=True,
        )
    print(
        f"[tw-public] mode={args.mode} ok={summary['ok_count']} "
        f"up_to_date={summary['up_to_date_count']} failed={summary['failed_count']} "
        f"empty={summary['empty_count']} coverage_complete={summary['coverage_complete']} "
        f"rows={summary['rows_total']}"
    )

    if summary["blocking_failed_count"]:
        if getattr(args, 'retry_working_capacity', False) and len(capacity_deferrals) == len(blocking_failures):
            sys.exit(75)
        sys.exit(1)


if __name__ == "__main__":
    main()
