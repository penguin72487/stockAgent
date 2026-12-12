from __future__ import annotations

try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet, parquet as _source_parquet_reader
except ModuleNotFoundError:
    from source_parquet_io import read_parquet as read_source_parquet, parquet as _source_parquet_reader
from stockagent.data.working_parquet import path_exists, require_source_acquisition_capacity, source_is_file, source_name
from stockagent.data.partitioned_parquet import discover_sources


import argparse
from collections.abc import Callable
import hashlib
import io
import json
import multiprocessing as mp
import os
import re
import socket
import shutil
import sys
import tempfile
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from concurrent.futures import CancelledError
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone, tzinfo
from html.parser import HTMLParser
import math
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tqdm import tqdm

from downloader.artifact_io import atomic_write_json, atomic_write_text, sha256_file
from stockagent.data.working_parquet import write_working_parquet
from downloader.quality_priority import pending_requests, prioritize_records, quality_attempt
from downloader.common import (
    SharedRateLimiter,
    run_source_cli,
    describe_rate_limit,
    load_env_file,
    resolve_request_interval,
)
from downloader.status import download_counts_failure_reason
from stockagent.data.tw_security import classify_tw_stock_or_etf
from stockagent.data.us_universe import is_us_broker_tradable_security

try:
    import pyarrow as pa
    import pyarrow.compute as pc
    from stockagent.data import parquet_io as pq
except Exception:  # pragma: no cover - optional runtime dependency guard
    pa = None
    pc = None
    pq = None

try:
    import polars as pl
except Exception:  # pragma: no cover - optional runtime dependency guard
    pl = None


ASSET_CLASSES = ("tw_stocks", "us_stocks", "crypto", "forex")
WEEKDAY_DAILY_ASSET_CLASSES = {"tw_stocks", "us_stocks", "forex"}
TWSE_SOURCES = {
    "listed": ("https://isin.twse.com.tw/isin/C_public.jsp?strMode=2", ".TW"),
    "otc": ("https://isin.twse.com.tw/isin/C_public.jsp?strMode=4", ".TWO"),
}
US_SYMBOL_SOURCES = (
    "https://www.nasdaqtrader.com/dynamic/symdir/nasdaqlisted.txt",
    "https://www.nasdaqtrader.com/dynamic/symdir/otherlisted.txt",
)
TWSE_DELISTED_SOURCES = (
    "https://wwwc.twse.com.tw/en/listed/suspend-listing.html",
    "https://wwwc.twse.com.tw/en/listed/delisted-company.html",
)
TPEX_DELISTED_SOURCES = (
    "https://www.tpex.org.tw/en-us/mainboard/termination.html",
    "https://www.tpex.org.tw/en-us/mainboard/terminated.html",
)
COINGECKO_COINS_LIST_URL = "https://api.coingecko.com/api/v3/coins/list"
YAHOO_CURRENCIES_URL = "https://finance.yahoo.com/markets/currencies/"
ALPHA_VANTAGE_LISTING_STATUS_URL = "https://www.alphavantage.co/query"
YAHOO_SYMBOL_SPLIT_PATTERN = re.compile(r"\s*,\s*")
TWSE_CODE_NAME_PATTERN = re.compile(r"^(?P<code>\d{4,6}[A-Z]{0,2})[\s\u3000]+(?P<name>.+)$")
TW_GENERIC_CODE_PATTERN = re.compile(r"\b(\d{4,6}[A-Z]{0,2})\b")
US_VALID_SYMBOL_PATTERN = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")
FOREX_YAHOO_SYMBOL_PATTERN = re.compile(r"\b([A-Z]{6}=X)\b")
FOREX_TICKER_PATTERN = re.compile(r"^[A-Z]{6}=X$")
CRYPTO_SYMBOL_PATTERN = re.compile(r"^[a-z]{2,8}$")
OUTPUT_COLUMNS = ["date", "open", "max", "min", "close", "Trading_Volume"]
BASE_OUTPUT_COLUMNS = ["date", "open", "max", "min", "close", "adjclose", "Trading_Volume"]
REPAIR_REQUIRED_COLUMNS = {"date", "open", "max", "min", "close", "adjclose", "Trading_Volume"}
YAHOO_ACQUISITION_CONTRACT_VERSION = 2
YAHOO_PRICE_SCHEMA_VERSION = 1
PARQUET_META_SOURCE_KEY = b"stockagent.source"
PARQUET_META_ASSET_CLASS_KEY = b"stockagent.asset_class"
PARQUET_META_REQUESTED_START_KEY = b"stockagent.yahoo_requested_start"
PARQUET_META_CHECKED_THROUGH_KEY = b"stockagent.yahoo_checked_through"
PARQUET_META_REQUESTED_END_KEY = b"stockagent.yahoo_requested_end"
PARQUET_META_FIRST_DATE_KEY = b"stockagent.first_date"
PARQUET_META_LAST_DATE_KEY = b"stockagent.last_date"
PARQUET_META_WRITE_TS_UTC_KEY = b"stockagent.write_ts_utc"
PARQUET_META_ACQUISITION_VERSION_KEY = b"stockagent.yahoo_acquisition_contract_version"
PARQUET_META_ACQUISITION_FINGERPRINT_KEY = b"stockagent.yahoo_acquisition_fingerprint"
UNVERIFIED_YAHOO_QUARANTINE_DIR = Path("quarantine") / "unverified_yahoo"
UNVERIFIED_YAHOO_QUARANTINE_JOURNAL = "events.jsonl"
QUARANTINE_ELIGIBLE_PRECHECK_STATUSES = frozenset(
    {
        "historical_start_unverified",
        "metadata_invalid",
        "schema_mismatch",
        "broken",
        "empty",
    }
)
BLACKLIST_TRIGGER_TEXT = "possibly delisted; no timezone found"
UNAVAILABLE_TRIGGER_TEXTS = (
    BLACKLIST_TRIGGER_TEXT,
    "possibly delisted",
    "no price data found",
    "no data found, symbol may be delisted",
    "quote not found",
    "unavailable or delisted",
)
YF_DOWNLOAD_HARD_TIMEOUT_SECONDS = int(os.environ.get("YF_DOWNLOAD_HARD_TIMEOUT_SECONDS", "60"))
# Yahoo's daily chart rejects ranges longer than 100 years (HTTP 422).
YAHOO_DAILY_MAX_REQUEST_DAYS = 36_500
_YAHOO_FETCH_INFLIGHT = threading.BoundedSemaphore(64)
YAHOO_CHART_429_COOLDOWN_SECONDS = float(
    os.environ.get("YAHOO_CHART_429_COOLDOWN_SECONDS", "600")
)
_YAHOO_CHART_ROUTE_LOCK = threading.Lock()
_YAHOO_CHART_DISABLED_UNTIL = 0.0


class RequestRateLimiter(SharedRateLimiter):
    def __init__(self, interval_seconds: float) -> None:
        super().__init__(interval_seconds, name="yahoo_finance")


def _yahoo_chart_route_available() -> bool:
    with _YAHOO_CHART_ROUTE_LOCK:
        return time.monotonic() >= _YAHOO_CHART_DISABLED_UNTIL


def _defer_yahoo_chart_route(seconds: float) -> None:
    global _YAHOO_CHART_DISABLED_UNTIL
    delay = max(0.0, float(seconds))
    if delay <= 0.0:
        return
    with _YAHOO_CHART_ROUTE_LOCK:
        _YAHOO_CHART_DISABLED_UNTIL = max(
            _YAHOO_CHART_DISABLED_UNTIL,
            time.monotonic() + delay,
        )


def _build_yfinance_rate_limited_session(
    limiter: RequestRateLimiter,
) -> object:
    """Create a yfinance-compatible session that meters every HTTP request."""

    try:
        import yfinance as yf
    except ImportError as exc:  # pragma: no cover - fintech environment contract
        raise RuntimeError("yfinance is required for the Yahoo fallback route") from exc

    # Keep yfinance's own tested curl_cffi/requests session implementation and
    # wrap its instance request method. A custom Session subclass can deadlock
    # with yfinance's singleton cookie/crumb manager under concurrent symbols.
    session = yf.Ticker("^TWII").session
    session._stockagent_limiter = limiter
    if not bool(getattr(session, "_stockagent_rate_limited", False)):
        original_request = session.request

        def rate_limited_request(*args, **kwargs):
            active_limiter = session._stockagent_limiter
            active_limiter.wait()
            try:
                response = original_request(*args, **kwargs)
            except Exception as exc:
                if "too many requests" in str(exc).lower():
                    active_limiter.defer(5.0)
                raise
            if int(getattr(response, "status_code", 0) or 0) == 429:
                active_limiter.defer(5.0)
            return response

        session.request = rate_limited_request
        session._stockagent_rate_limited = True
    return session


def _strict_yfinance_history(yfinance, ticker, **kwargs):
    debug = getattr(getattr(yfinance, "config", None), "debug", None)
    if hasattr(debug, "hide_exceptions"):
        debug.hide_exceptions = False
        return ticker.history(**kwargs)
    return ticker.history(**kwargs, raise_errors=True)


def _warm_yfinance_session(session: object, limiter: RequestRateLimiter) -> None:
    """Initialize Yahoo cookie/crumb state once before threaded chart reads."""

    if bool(getattr(session, "_stockagent_warmed", False)):
        return
    import yfinance as yf

    last_error: BaseException | None = None
    for attempt in range(3):
        try:
            frame = _strict_yfinance_history(
                yf, yf.Ticker("2330.TW", session=session),
                period="5d",
                interval="1d",
                actions=False,
                auto_adjust=False,
                timeout=20,
            )
            if frame is None or bool(frame.empty):
                raise RuntimeError("Yahoo session warmup returned no 2330.TW rows")
            session._stockagent_warmed = True
            return
        except Exception as exc:
            last_error = exc
            message = str(exc).lower()
            if "too many requests" in message or "rate limit" in message:
                limiter.defer(5.0 * (2**attempt))
            elif attempt < 2:
                time.sleep(0.8 * (attempt + 1))
    raise RuntimeError(f"Yahoo session warmup failed: {last_error}")


def _env_truthy(name: str, default: str = "0") -> bool:
    return os.environ.get(name, default).strip().lower() in {"1", "true", "on", "yes"}


def _strict_no_fallback(args: argparse.Namespace | None = None) -> bool:
    if args is not None:
        # Environment variables are an input-boundary concern: ``parse_args``
        # already folds STOCKAGENT_STRICT_NO_FALLBACK into this field.  Once a
        # namespace has been passed down, do not let ambient process state
        # silently change symbol resolution (notably after another in-process
        # workflow has toggled the shared training environment).
        return bool(getattr(args, "strict_no_fallback", False))
    return _env_truthy("STOCKAGENT_STRICT_NO_FALLBACK", "0")


def _is_incremental_mode(args: argparse.Namespace) -> bool:
    return str(getattr(args, "mode", "")).strip().lower() in {"incremental", "daily-update"}


def _mode_label(args: argparse.Namespace) -> str:
    return str(getattr(args, "mode", "") or "download")


YF_CRYPTO_INTRADAY_INTERVAL = "1m"
YF_CRYPTO_INTRADAY_SECONDS = 60
# Yahoo/yfinance exposes only a short rolling one-minute window.  Seven days
# stays inside the upstream boundary even when the inclusive/exclusive dates
# straddle a UTC day boundary.
YF_CRYPTO_MAX_LOOKBACK_DAYS = 7
DEFAULT_SYMBOLS: dict[str, list[tuple[str, str, str]]] = {
    "us_stocks": [
        ("AAPL", "Apple", "AAPL"),
        ("MSFT", "Microsoft", "MSFT"),
        ("NVDA", "NVIDIA", "NVDA"),
        ("AMZN", "Amazon", "AMZN"),
        ("GOOGL", "Alphabet", "GOOGL"),
        ("META", "Meta", "META"),
        ("TSLA", "Tesla", "TSLA"),
        ("NFLX", "Netflix", "NFLX"),
        ("AMD", "AMD", "AMD"),
        ("AVGO", "Broadcom", "AVGO"),
        ("COST", "Costco", "COST"),
        ("WMT", "Walmart", "WMT"),
        ("LLY", "Eli Lilly", "LLY"),
        ("UNH", "UnitedHealth", "UNH"),
        ("XOM", "Exxon Mobil", "XOM"),
        ("JNJ", "Johnson & Johnson", "JNJ"),
        ("PG", "Procter & Gamble", "PG"),
        ("KO", "Coca-Cola", "KO"),
        ("PEP", "PepsiCo", "PEP"),
        ("ORCL", "Oracle", "ORCL"),
        ("CRM", "Salesforce", "CRM"),
        ("ADBE", "Adobe", "ADBE"),
        ("CSCO", "Cisco", "CSCO"),
        ("QCOM", "Qualcomm", "QCOM"),
        ("INTC", "Intel", "INTC"),
        ("IBM", "IBM", "IBM"),
        ("UBER", "Uber", "UBER"),
        ("PLTR", "Palantir", "PLTR"),
        ("SHOP", "Shopify", "SHOP"),
        ("CRWD", "CrowdStrike", "CRWD"),
        ("JPM", "JPMorgan Chase", "JPM"),
        ("BAC", "Bank of America", "BAC"),
        ("GS", "Goldman Sachs", "GS"),
        ("V", "Visa", "V"),
        ("MA", "Mastercard", "MA"),
        ("SPY", "SPDR S&P 500 ETF", "SPY"),
        ("QQQ", "Invesco QQQ", "QQQ"),
        ("DIA", "SPDR Dow Jones ETF", "DIA"),
        ("IWM", "iShares Russell 2000 ETF", "IWM"),
        ("VTI", "Vanguard Total Stock Market ETF", "VTI"),
        ("VOO", "Vanguard S&P 500 ETF", "VOO"),
        ("XLK", "Technology Select Sector SPDR Fund", "XLK"),
        ("XLF", "Financial Select Sector SPDR Fund", "XLF"),
        ("XLE", "Energy Select Sector SPDR Fund", "XLE"),
        ("XLV", "Health Care Select Sector SPDR Fund", "XLV"),
        ("ARKK", "ARK Innovation ETF", "ARKK"),
        ("SMH", "VanEck Semiconductor ETF", "SMH"),
        ("SOXX", "iShares Semiconductor ETF", "SOXX"),
        ("TLT", "iShares 20+ Year Treasury Bond ETF", "TLT"),
        ("GLD", "SPDR Gold Shares", "GLD"),
        ("SLV", "iShares Silver Trust", "SLV"),
    ],
    "crypto": [
        ("BTCUSD", "Bitcoin", "BTC-USD"),
        ("ETHUSD", "Ethereum", "ETH-USD"),
        ("USDTUSD", "Tether", "USDT-USD"),
        ("USDCUSD", "USD Coin", "USDC-USD"),
        ("SOLUSD", "Solana", "SOL-USD"),
        ("BNBUSD", "BNB", "BNB-USD"),
        ("XRPUSD", "XRP", "XRP-USD"),
        ("DOGEUSD", "Dogecoin", "DOGE-USD"),
        ("ADAUSD", "Cardano", "ADA-USD"),
        ("AVAXUSD", "Avalanche", "AVAX-USD"),
        ("TRXUSD", "TRON", "TRX-USD"),
        ("TONUSD", "Toncoin", "TON11419-USD"),
        ("LINKUSD", "Chainlink", "LINK-USD"),
        ("DOTUSD", "Polkadot", "DOT-USD"),
        ("MATICUSD", "Polygon", "MATIC-USD"),
        ("LTCUSD", "Litecoin", "LTC-USD"),
        ("BCHUSD", "Bitcoin Cash", "BCH-USD"),
        ("ATOMUSD", "Cosmos", "ATOM-USD"),
        ("UNIUSD", "Uniswap", "UNI7083-USD"),
        ("XLMUSD", "Stellar", "XLM-USD"),
        ("ETCUSD", "Ethereum Classic", "ETC-USD"),
        ("FILUSD", "Filecoin", "FIL-USD"),
        ("NEARUSD", "NEAR Protocol", "NEAR-USD"),
        ("APTUSD", "Aptos", "APT21794-USD"),
        ("ALGOUSD", "Algorand", "ALGO-USD"),
        ("VETUSD", "VeChain", "VET-USD"),
        ("ICPUSD", "Internet Computer", "ICP-USD"),
        ("HBARUSD", "Hedera", "HBAR-USD"),
        ("SUIUSD", "Sui", "SUI20947-USD"),
        ("SEIUSD", "Sei", "SEI23149-USD"),
        ("AAVEUSD", "Aave", "AAVE-USD"),
        ("MKRUSD", "Maker", "MKR-USD"),
        ("ARBUSD", "Arbitrum", "ARB11841-USD"),
        ("OPUSD", "Optimism", "OP-USD"),
        ("PEPEUSD", "Pepe", "PEPE24478-USD"),
        ("SHIBUSD", "Shiba Inu", "SHIB-USD"),
        ("INJUSD", "Injective", "INJ-USD"),
        ("RENDERUSD", "Render", "RNDR-USD"),
        ("KASUSD", "Kaspa", "KAS-USD"),
        ("TIAUSD", "Celestia", "TIA22861-USD"),
    ],
    "forex": [
        ("EURUSD", "Euro / US Dollar", "EURUSD=X"),
        ("GBPUSD", "British Pound / US Dollar", "GBPUSD=X"),
        ("USDJPY", "US Dollar / Japanese Yen", "USDJPY=X"),
        ("AUDUSD", "Australian Dollar / US Dollar", "AUDUSD=X"),
        ("USDCAD", "US Dollar / Canadian Dollar", "USDCAD=X"),
        ("USDCHF", "US Dollar / Swiss Franc", "USDCHF=X"),
        ("NZDUSD", "New Zealand Dollar / US Dollar", "NZDUSD=X"),
        ("EURJPY", "Euro / Japanese Yen", "EURJPY=X"),
        ("EURGBP", "Euro / British Pound", "EURGBP=X"),
        ("EURCHF", "Euro / Swiss Franc", "EURCHF=X"),
        ("EURAUD", "Euro / Australian Dollar", "EURAUD=X"),
        ("EURNZD", "Euro / New Zealand Dollar", "EURNZD=X"),
        ("EURCAD", "Euro / Canadian Dollar", "EURCAD=X"),
        ("GBPJPY", "British Pound / Japanese Yen", "GBPJPY=X"),
        ("GBPCHF", "British Pound / Swiss Franc", "GBPCHF=X"),
        ("GBPAUD", "British Pound / Australian Dollar", "GBPAUD=X"),
        ("GBPCAD", "British Pound / Canadian Dollar", "GBPCAD=X"),
        ("AUDJPY", "Australian Dollar / Japanese Yen", "AUDJPY=X"),
        ("AUDNZD", "Australian Dollar / New Zealand Dollar", "AUDNZD=X"),
        ("AUDCAD", "Australian Dollar / Canadian Dollar", "AUDCAD=X"),
        ("AUDCHF", "Australian Dollar / Swiss Franc", "AUDCHF=X"),
        ("CADJPY", "Canadian Dollar / Japanese Yen", "CADJPY=X"),
        ("CHFJPY", "Swiss Franc / Japanese Yen", "CHFJPY=X"),
        ("NZDJPY", "New Zealand Dollar / Japanese Yen", "NZDJPY=X"),
        ("NZDCAD", "New Zealand Dollar / Canadian Dollar", "NZDCAD=X"),
        ("NZDCHF", "New Zealand Dollar / Swiss Franc", "NZDCHF=X"),
        ("CADCHF", "Canadian Dollar / Swiss Franc", "CADCHF=X"),
        ("USDSEK", "US Dollar / Swedish Krona", "USDSEK=X"),
        ("USDNOK", "US Dollar / Norwegian Krone", "USDNOK=X"),
        ("USDDKK", "US Dollar / Danish Krone", "USDDKK=X"),
        ("USDHKD", "US Dollar / Hong Kong Dollar", "USDHKD=X"),
        ("USDSGD", "US Dollar / Singapore Dollar", "USDSGD=X"),
        ("USDZAR", "US Dollar / South African Rand", "USDZAR=X"),
        ("USDMXN", "US Dollar / Mexican Peso", "USDMXN=X"),
        ("USDTRY", "US Dollar / Turkish Lira", "USDTRY=X"),
        ("USDINR", "US Dollar / Indian Rupee", "USDINR=X"),
        ("USDBRL", "US Dollar / Brazilian Real", "USDBRL=X"),
        ("USDKRW", "US Dollar / South Korean Won", "USDKRW=X"),
    ],
}

# Expanded offline fallback used when web discovery is rate-limited.
FOREX_EXPANDED_FALLBACK_YAHOO_SYMBOLS: tuple[str, ...] = (
    "EURUSD=X", "GBPUSD=X", "AUDUSD=X", "NZDUSD=X", "USDJPY=X", "USDCHF=X", "USDCAD=X",
    "EURJPY=X", "EURGBP=X", "EURCHF=X", "EURAUD=X", "EURNZD=X", "EURCAD=X", "EURSEK=X", "EURNOK=X",
    "GBPJPY=X", "GBPCHF=X", "GBPAUD=X", "GBPCAD=X", "GBPNZD=X", "GBPSEK=X", "GBPNOK=X",
    "AUDJPY=X", "AUDNZD=X", "AUDCAD=X", "AUDCHF=X", "AUDSGD=X",
    "NZDJPY=X", "NZDCAD=X", "NZDCHF=X", "NZDSGD=X",
    "CADJPY=X", "CADCHF=X", "CHFJPY=X",
    "USDSEK=X", "USDNOK=X", "USDDKK=X", "USDPLN=X", "USDHUF=X", "USDCZK=X",
    "USDHKD=X", "USDSGD=X", "USDTHB=X", "USDMYR=X", "USDIDR=X", "USDPHP=X", "USDTWD=X",
    "USDZAR=X", "USDMXN=X", "USDBRL=X", "USDCLP=X", "USDCOP=X", "USDPEN=X",
    "USDTRY=X", "USDINR=X", "USDKRW=X", "USDCNH=X", "USDCNY=X",
)

FALLBACK_SYMBOL_MANIFESTS: dict[str, Path] = {
    "tw_stocks": Path("configs") / "fallback_tw_stocks_symbols.csv",
    "us_stocks": Path("configs") / "fallback_us_stocks_symbols.csv",
    "crypto": Path("configs") / "fallback_crypto_symbols.csv",
    "forex": Path("configs") / "fallback_forex_symbols.csv",
}

TW_INCLUDED_SECTION_LABELS: dict[str, set[str]] = {
    "listed": {"股票", "特別股", "ETF"},
    "otc": {"股票", "特別股", "ETF"},
}
TW_SUPPORTED_ACTIVE_CODE_PATTERN = re.compile(r"^(?:\d{4}[A-Z]?|00[0-9A-Z]{3,4})$")
TW_EXCLUDED_ACTIVE_NAME_PATTERN = re.compile(r"(權證|牛證|熊證|元展|展延)")
TW_SECURITY_CLASSIFIER_EXCLUSION_REASON = (
    "tw_security_classifier_not_normal_broker_tradable_stock_or_etf"
)
TW_ACTIVE_SECURITY_EXCLUSION_REASON = "unsupported_tw_active_security_name_or_code"


@dataclass(slots=True)
class SymbolRecord:
    code: str
    name: str
    market: str
    yahoo_symbol: str


@dataclass(slots=True, frozen=True)
class ExcludedSymbolRecord:
    code: str
    name: str
    market: str
    yahoo_symbol: str
    reason: str


@dataclass(slots=True)
class DownloadResult:
    asset_class: str
    code: str
    yahoo_symbol: str
    market: str
    status: str
    rows: int
    output_path: str | None
    message: str | None = None
    first_date: str | None = None
    last_date: str | None = None
    checked_through_date: str | None = None


class YahooRateLimitedError(RuntimeError):
    pass


@dataclass(slots=True)
class ExistingFileInfo:
    first_date: str | None
    last_date: str | None
    error: str | None
    columns: set[str]
    checked_through_date: str | None = None
    requested_start_date: str | None = None
    source: str | None = None
    asset_class: str | None = None
    metadata_error: str | None = None


@dataclass(slots=True)
class RepairCheck:
    record: SymbolRecord
    status: str
    output_path: Path
    first_date: str | None
    last_date: str | None
    repair_start_date: str | None
    merge_existing: bool = True
    message: str | None = None
    checked_through_date: str | None = None


@dataclass(slots=True)
class SymbolResolution:
    scheduled_records: list[SymbolRecord]
    manifest_records: list[SymbolRecord]
    new_codes: set[str]
    active_discovery_symbols: set[str] = field(default_factory=set)
    excluded_records: list[ExcludedSymbolRecord] = field(default_factory=list)

    @property
    def active_records(self) -> list[SymbolRecord]:
        return self.scheduled_records


def _blacklist_file_path(output_dir: Path) -> Path:
    return output_dir / "yahoo_blacklist.txt"


def _whitelist_file_path(output_dir: Path) -> Path:
    return output_dir / "yahoo_whitelist.txt"


def _load_blacklist(path: Path) -> set[str]:
    if not path_exists(path):
        return set()
    symbols: set[str] = set()
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            value = line.strip().upper()
            if not value or value.startswith("#"):
                continue
            symbols.add(value)
    return symbols


def _load_whitelist(path: Path) -> set[str]:
    if not path_exists(path):
        return set()
    symbols: set[str] = set()
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            value = line.strip().upper()
            if not value or value.startswith("#"):
                continue
            symbols.add(value)
    return symbols


def _append_blacklist_symbol(path: Path, symbol: str) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(f"{symbol}\n")


def _append_whitelist_symbol(path: Path, symbol: str) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(f"{symbol}\n")


def _rewrite_symbol_file(path: Path, symbols: set[str]) -> None:
    """Rewrite symbol list file with a deduplicated sorted snapshot."""
    ordered = sorted(sym for sym in symbols if sym)
    with path.open("w", encoding="utf-8") as handle:
        for sym in ordered:
            handle.write(f"{sym}\n")


def _clear_blacklist_candidates(
    *,
    blacklist_symbols: set[str],
    blacklist_path: Path,
    candidates: set[str],
    reason: str,
) -> int:
    """Remove candidate symbols from blacklist set+file and return cleared count."""
    if not candidates:
        return 0
    cleared = blacklist_symbols & {c.upper() for c in candidates if c}
    if not cleared:
        return 0
    blacklist_symbols -= cleared
    _rewrite_symbol_file(blacklist_path, blacklist_symbols)
    print(
        f"[repair] cleared {len(cleared)} blacklist entries for {reason} "
        "to allow fresh retry (will re-blacklist if still unavailable)"
    )
    return len(cleared)


def _blacklist_symbol(
    symbol: str,
    blacklist_symbols: set[str] | None,
    blacklist_path: Path | None,
    blacklist_lock: threading.Lock | None,
) -> None:
    if blacklist_symbols is None or blacklist_path is None:
        return

    normalized = symbol.strip().upper()
    if not normalized:
        return

    if blacklist_lock is None:
        if normalized in blacklist_symbols:
            return
        blacklist_symbols.add(normalized)
        _append_blacklist_symbol(blacklist_path, normalized)
        return

    with blacklist_lock:
        if normalized in blacklist_symbols:
            return
        blacklist_symbols.add(normalized)
        _append_blacklist_symbol(blacklist_path, normalized)


def _blacklist_record_symbols(
    raw_symbols: str,
    blacklist_symbols: set[str] | None,
    blacklist_path: Path | None,
    blacklist_lock: threading.Lock | None,
) -> None:
    candidates = [symbol for symbol in YAHOO_SYMBOL_SPLIT_PATTERN.split(raw_symbols.strip()) if symbol]
    if not candidates:
        candidates = [raw_symbols.strip()]
    for symbol in candidates:
        _blacklist_symbol(symbol, blacklist_symbols, blacklist_path, blacklist_lock)


def _whitelist_symbol(
    symbol: str,
    whitelist_symbols: set[str] | None,
    whitelist_path: Path | None,
    whitelist_lock: threading.Lock | None,
) -> None:
    if whitelist_symbols is None or whitelist_path is None:
        return

    normalized = symbol.strip().upper()
    if not normalized:
        return

    if whitelist_lock is None:
        if normalized in whitelist_symbols:
            return
        whitelist_symbols.add(normalized)
        _append_whitelist_symbol(whitelist_path, normalized)
        return

    with whitelist_lock:
        if normalized in whitelist_symbols:
            return
        whitelist_symbols.add(normalized)
        _append_whitelist_symbol(whitelist_path, normalized)
        return


def parse_args() -> argparse.Namespace:
    load_env_file(REPO_ROOT / ".env", allowed_names=("ALPHAVANTAGE_API_KEY",))
    parser = argparse.ArgumentParser(description="Download Yahoo Finance OHLCV data into asset-specific parquet directories.")
    parser.add_argument(
        "--mode",
        choices=["download", "repair", "incremental", "daily-update"],
        default="download",
        help=(
            "download: grab the configured universe; "
            "repair: check existing parquet files and refill missing/stale data; "
            "incremental: refresh missing/stale data; crypto uses 1m bars; "
            "daily-update: deprecated alias for incremental."
        ),
    )
    parser.add_argument(
        "--asset",
        choices=[*ASSET_CLASSES, "all"],
        default="all",
        help="Asset class to download. 'all' downloads tw_stocks, us_stocks, crypto, and forex.",
    )
    parser.add_argument("--output-root", default="data_yahoo", help="Root directory containing one subfolder per asset class.")
    parser.add_argument("--output-dir", default=None, help="Optional explicit output directory. Only valid when --asset is not 'all'.")
    parser.add_argument("--start-date", default="2000-01-01", help="Inclusive start date in YYYY-MM-DD.")
    parser.add_argument(
        "--verify-us-history-head",
        action="store_true",
        help=(
            "For US daily stocks, retry files whose recorded requested start is "
            "later than --start-date (or absent). Preserve valid local history "
            "if the provider no longer serves an older/delisted symbol."
        ),
    )
    parser.add_argument("--end-date", default=date.today().isoformat(), help="Inclusive end date in YYYY-MM-DD.")
    parser.add_argument(
        "--workers",
        type=int,
        default=max(1, os.cpu_count() or 1),
        help="Maximum parallel Yahoo requests.",
    )
    parser.add_argument(
        "--asset-workers",
        type=int,
        default=1,
        help="When --asset all, run up to this many asset classes in parallel.",
    )
    parser.add_argument("--retries", type=int, default=2, help="Retries per symbol when Yahoo temporarily fails.")
    parser.add_argument(
        "--request-interval",
        type=float,
        default=None,
        help=(
            "Minimum seconds between Yahoo chart requests across all threads and "
            "processes. Defaults to the provider policy (8 requests/second)."
        ),
    )
    parser.add_argument("--refresh", action="store_true", help="Re-download full history even if parquet exists.")
    parser.add_argument("--limit", type=int, default=None, help="Only process the first N symbols after filtering.")
    parser.add_argument("--symbols", nargs="+", default=None, help="Override symbols for the selected asset. Values can be codes or Yahoo symbols.")
    parser.add_argument("--symbols-file", default=None, help="Plain-text file with one symbol per line. Overrides default asset presets.")
    parser.add_argument(
        "--repair-legacy-crypto-daily", action="store_true",
        help="Dispatch exact, identity-verified daily recovery intents from the legacy crypto quality queue.",
    )
    parser.add_argument(
        "--include-tw-delisted",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Include TWSE/TPEx delisted symbol candidates in tw_stocks universe.",
    )
    parser.add_argument(
        "--tw-delisted-dir",
        default=None,
        help=(
            "Optional canonical TW public directory containing "
            "twse_delisted_company.parquet and tpex_delisted_company.parquet."
        ),
    )
    parser.add_argument(
        "--verify-tw-delisted-history",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "In repair mode, query TW delisted records that lack durable Yahoo "
            "start/checked-through metadata instead of treating them as skipped."
        ),
    )
    parser.add_argument(
        "--include-us-delisted",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Include US delisted symbols via Alpha Vantage LISTING_STATUS when API key is available.",
    )
    parser.add_argument(
        "--alpha-vantage-api-key",
        default=os.environ.get("ALPHAVANTAGE_API_KEY", ""),
        help="Alpha Vantage API key for US delisted listing status (or set ALPHAVANTAGE_API_KEY env).",
    )
    parser.add_argument(
        "--repair-overlap-days",
        type=int,
        default=7,
        help="In repair mode, re-download this many overlap days before the local last date before merging.",
    )
    parser.add_argument(
        "--precheck-file-timeout-seconds",
        type=int,
        default=20,
        help="Max seconds to inspect one parquet during precheck; 0 disables timeout.",
    )
    parser.add_argument(
        "--repair-symbol-timeout-seconds",
        type=int,
        default=90,
        help=(
            "Cooperative wall-clock budget for one started symbol's repair and "
            "retries; expiry blocks another request or parquet commit. "
            "An already in-flight provider call cannot be forcibly cancelled. "
            "0 disables the per-symbol budget."
        ),
    )
    parser.add_argument(
        "--rate-limit-abort-after",
        type=int,
        default=20,
        help=(
            "Abort a symbol batch after this many completed requests when all completed failures "
            "look like Yahoo HTTP 429 rate limiting. Set 0 to disable."
        ),
    )
    parser.add_argument(
        "--daily-stale-max-lag-days",
        type=int,
        default=14,
        help=(
            "Only for --mode incremental/daily-update: skip symbols whose local last date lags target end date "
            "by more than this many days. Set 0 to disable."
        ),
    )
    parser.add_argument(
        "--daily-discover-symbols",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Only for --mode incremental/daily-update: merge fresh stock listings and delisted candidates "
            "from upstream symbol sources into the local tracked universe."
        ),
    )
    parser.add_argument(
        "--daily-retry-known-missing-symbols",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Only for --mode incremental/daily-update: retry symbols that are already present in symbols.csv "
            "but still have no local parquet/whitelist entry. Default false prevents repeated "
            "downloads of known Yahoo-unavailable candidates."
        ),
    )
    parser.add_argument(
        "--retry-blacklisted-repair-symbols",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Retry symbols in yahoo_blacklist.txt during repair/daily-update by clearing them "
            "from the blacklist before download. Default false keeps unavailable symbols stable."
        ),
    )
    parser.add_argument(
        "--strict-no-fallback",
        action=argparse.BooleanOptionalAction,
        default=_env_truthy("STOCKAGENT_STRICT_NO_FALLBACK", "0"),
        help="Fail instead of using static/cached/local symbol-universe fallback when discovery fails.",
    )
    parser.add_argument(
        "--fail-on-any-error",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Exit nonzero when any final symbol download is failed or still stale; "
            "canonical rebuilds should enable this strict gate."
        ),
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional scheduler run identity for exact source-summary correlation.",
    )
    return parser.parse_args()


def _parse_date(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%d")


def _today_str() -> str:
    return date.today().isoformat()


def _require_polars() -> object:
    if pl is None:
        raise RuntimeError("download_yahoo_ohlcv.py requires polars for dataframe operations")
    return pl


def _empty_feature_frame() -> object:
    _require_polars()
    return pl.DataFrame({column: [] for column in BASE_OUTPUT_COLUMNS})


def _coerce_to_date(value: object) -> date | None:
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if hasattr(value, "item"):
        try:
            value = value.item()
        except Exception:
            pass
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    value_text = str(value).strip()
    if not value_text or value_text.lower() in {"nan", "nat", "none", "null"}:
        return None
    value_text = value_text.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(value_text).date()
    except ValueError:
        try:
            return date.fromisoformat(value_text[:10])
        except ValueError:
            return None


def _decode_metadata_date(value: bytes | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    value = str(value).strip()
    if not value:
        return None
    parsed = _coerce_to_date(value)
    return parsed.isoformat() if parsed is not None else None


def _decode_metadata_text(value: bytes | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            return None
    normalized = str(value).strip()
    return normalized or None


def _frame_date_bounds(frame: object) -> tuple[str | None, str | None]:
    _require_polars()
    if frame.is_empty() or "date" not in frame.columns:
        return None, None
    bounds = frame.select(
        pl.col("date").min().alias("first_date"),
        pl.col("date").max().alias("last_date"),
    )
    if bounds.is_empty():
        return None, None
    row = bounds.to_dicts()[0]
    first = _coerce_to_date(row.get("first_date"))
    last = _coerce_to_date(row.get("last_date"))
    if first is None or last is None:
        return None, None
    return first.isoformat(), last.isoformat()


def _datetime_expression(frame: object, column: str = "date") -> object:
    _require_polars()
    dtype = frame.schema.get(column)
    expr = pl.col(column)
    if dtype == pl.String:
        return expr.str.to_datetime(strict=False).cast(pl.Datetime("us"), strict=False).alias(column)
    if dtype == pl.Date:
        return expr.cast(pl.Datetime("us"), strict=False).alias(column)
    return expr.cast(pl.Datetime("us"), strict=False).alias(column)


def _previous_weekday(value: date) -> date:
    while value.weekday() >= 5:
        value -= timedelta(days=1)
    return value


def _effective_repair_target_end_date(asset_class: str, args: argparse.Namespace) -> date:
    requested = _parse_date(args.end_date or _today_str()).date()
    if not _is_incremental_mode(args):
        return requested
    if asset_class not in WEEKDAY_DAILY_ASSET_CLASSES:
        return requested
    return _previous_weekday(requested)


def _daily_update_target_adjustment_reason(asset_class: str, requested: date, effective: date) -> str | None:
    if requested == effective:
        return None
    if asset_class in WEEKDAY_DAILY_ASSET_CLASSES and requested.weekday() >= 5:
        return "weekend_non_trading_day"
    return "calendar_adjustment"


def _read_parquet_row_count(output_path: Path) -> int:
    if pq is not None:
        return int(pq.ParquetFile(output_path, memory_map=True).metadata.num_rows)
    raise RuntimeError("reading parquet requires pyarrow")


def _read_parquet_frame(output_path: Path) -> object:
    _require_polars()
    if pq is None:
        raise RuntimeError("reading parquet requires pyarrow")
    return pl.from_arrow(pq.read_table(output_path, memory_map=True))


def _date_bounds_from_arrow_table(table: object) -> tuple[str | None, str | None]:
    if pc is None or table.num_rows == 0:
        return None, None
    bounds = pc.min_max(table.column("date")).as_py()
    first = _coerce_to_date(bounds.get("min"))
    last = _coerce_to_date(bounds.get("max"))
    if first is None or last is None:
        return None, None
    return first.isoformat(), last.isoformat()


def _date_bounds_from_parquet_metadata(parquet_metadata: object, date_column_index: int) -> tuple[str | None, str | None]:
    first: date | None = None
    last: date | None = None
    try:
        row_group_count = int(parquet_metadata.num_row_groups)
    except Exception:
        return None, None
    for row_group_idx in range(row_group_count):
        try:
            stats = parquet_metadata.row_group(row_group_idx).column(date_column_index).statistics
        except Exception:
            continue
        if stats is None or not bool(getattr(stats, "has_min_max", False)):
            continue
        min_date = _coerce_to_date(stats.min)
        max_date = _coerce_to_date(stats.max)
        if min_date is not None:
            first = min_date if first is None else min(first, min_date)
        if max_date is not None:
            last = max_date if last is None else max(last, max_date)
    if first is None or last is None:
        return None, None
    return first.isoformat(), last.isoformat()


def _load_existing_file_info_pyarrow(output_path: Path) -> ExistingFileInfo | None:
    if pq is None:
        return None
    try:
        parquet_metadata = pq.read_metadata(output_path)
        arrow_schema = parquet_metadata.schema.to_arrow_schema()
        columns = set(arrow_schema.names)
        metadata = dict(parquet_metadata.metadata or {})
        metadata.update(arrow_schema.metadata or {})
        checked_through = _decode_metadata_date(metadata.get(PARQUET_META_CHECKED_THROUGH_KEY))
        requested_start = _decode_metadata_date(
            metadata.get(PARQUET_META_REQUESTED_START_KEY)
        )
        source = _decode_metadata_text(metadata.get(PARQUET_META_SOURCE_KEY))
        asset_class = _decode_metadata_text(
            metadata.get(PARQUET_META_ASSET_CLASS_KEY)
        )
    except Exception as exc:
        return ExistingFileInfo(None, None, f"schema_error: {exc}", set())

    metadata_problems: list[str] = []
    if source != "yahoo":
        metadata_problems.append(f"source={source!r}, expected='yahoo'")
    if asset_class is None:
        metadata_problems.append("asset_class is missing or invalid")
    if requested_start is None:
        metadata_problems.append("yahoo_requested_start is missing or invalid")
    if checked_through is None:
        metadata_problems.append("yahoo_checked_through is missing or invalid")
    metadata_error = "; ".join(metadata_problems) or None

    info_metadata = {
        "checked_through_date": checked_through,
        "requested_start_date": requested_start,
        "source": source,
        "asset_class": asset_class,
        "metadata_error": metadata_error,
    }

    if "date" not in columns:
        return ExistingFileInfo(
            None,
            None,
            "empty",
            columns,
            **info_metadata,
        )

    first_meta = _decode_metadata_date(metadata.get(PARQUET_META_FIRST_DATE_KEY))
    last_meta = _decode_metadata_date(metadata.get(PARQUET_META_LAST_DATE_KEY))
    if first_meta is not None and last_meta is not None:
        return ExistingFileInfo(
            first_meta,
            last_meta,
            None,
            columns,
            **info_metadata,
        )

    try:
        date_column_index = arrow_schema.get_field_index("date")
    except Exception:
        date_column_index = -1
    if date_column_index >= 0:
        first_date, last_date = _date_bounds_from_parquet_metadata(parquet_metadata, date_column_index)
        if first_date is not None and last_date is not None:
            return ExistingFileInfo(
                first_date,
                last_date,
                None,
                columns,
                **info_metadata,
            )

    try:
        date_table = pq.read_table(output_path, columns=["date"], memory_map=True)
        first_date, last_date = _date_bounds_from_arrow_table(date_table)
    except Exception as exc:
        return ExistingFileInfo(
            None,
            None,
            f"read_error: {exc}",
            columns,
            **info_metadata,
        )
    if first_date is None or last_date is None:
        return ExistingFileInfo(
            None,
            None,
            "no_valid_date",
            columns,
            **info_metadata,
        )
    return ExistingFileInfo(
        first_date,
        last_date,
        None,
        columns,
        **info_metadata,
    )


def _repair_required_columns(asset_class: str) -> set[str]:
    if asset_class not in ASSET_CLASSES:
        raise ValueError(f"Unknown Yahoo asset class: {asset_class}")
    # The canonical forex writer deliberately removes all-zero/null volume.
    # Requiring that column here would re-download the full history every day.
    # Stock and crypto volumes remain mandatory; no synthetic volume is added.
    if asset_class == "forex":
        return REPAIR_REQUIRED_COLUMNS - {"Trading_Volume"}
    return REPAIR_REQUIRED_COLUMNS.copy()


def acquisition_contract(asset_class: str) -> dict[str, object]:
    contract = {
        "version": YAHOO_ACQUISITION_CONTRACT_VERSION,
        "price_schema_version": YAHOO_PRICE_SCHEMA_VERSION,
        "source": "yahoo",
        "asset_class": asset_class,
        "interval": YF_CRYPTO_INTRADAY_INTERVAL if asset_class == "crypto" else "1d",
        "required_columns": sorted(_repair_required_columns(asset_class)),
        "volume_policy": "optional_nonzero" if asset_class == "forex" else "required",
        "source_metadata_validation": "strict",
    }
    encoded = json.dumps(contract, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return {**contract, "fingerprint": hashlib.sha256(encoded).hexdigest()}


def _prepare_arrow_table_for_write(frame: object) -> object:
    _require_polars()
    ordered_columns = [column for column in BASE_OUTPUT_COLUMNS if column in frame.columns] + [
        column for column in frame.columns if column not in set(BASE_OUTPUT_COLUMNS)
    ]
    polars_frame = frame.select([column for column in ordered_columns if column in frame.columns])
    if "date" in polars_frame.columns:
        polars_frame = (
            polars_frame.with_columns(_datetime_expression(polars_frame))
            .drop_nulls("date")
            .sort("date")
            .unique(subset=["date"], keep="last", maintain_order=True)
        )
    return polars_frame.to_arrow()


def _fsync_file(path: Path) -> None:
    try:
        with path.open("rb") as handle:
            os.fsync(handle.fileno())
    except OSError:
        pass


def _fsync_directory(path: Path) -> None:
    if os.name != "posix":
        return
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _append_jsonl_event(path: Path, event: dict[str, object]) -> None:
    encoded = (
        json.dumps(event, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode("utf-8")
    descriptor = os.open(
        path,
        os.O_WRONLY | os.O_CREAT | os.O_APPEND,
        0o644,
    )
    try:
        written = os.write(descriptor, encoded)
        if written != len(encoded):
            raise OSError(
                f"short append-only JSONL write: wrote={written} expected={len(encoded)}"
            )
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _quarantine_unverified_yahoo_file(
    *,
    output_dir: Path,
    record: SymbolRecord,
    original_path: Path,
    precheck_status: str,
    reason: str,
) -> Path | None:
    """Atomically preserve an unverified active Yahoo parquet with an audit event."""

    if not source_is_file(original_path):
        return None
    from stockagent.data.working_parquet import reference_path
    from stockagent.data.parquet_lineage import ParquetLineage
    reference = reference_path(original_path)
    if reference.is_file():
        # Quarantine the selector, preserving every immutable payload and its
        # real byte lineage. This is evidence JSON, never disguised Parquet.
        with ParquetLineage(original_path) as source:
            lineage = source.identity
        quarantine_dir = output_dir / UNVERIFIED_YAHOO_QUARANTINE_DIR
        quarantine_dir.mkdir(parents=True, exist_ok=True)
        token = f'{time.time_ns()}.{os.getpid()}'
        destination = quarantine_dir / f'{original_path.stem}.{lineage["files"][0]["sha256"][:16]}.{token}.source.json'
        baseline = None
        if original_path.is_file():
            baseline = quarantine_dir / f'{original_path.stem}.{token}.preserved.parquet'
            os.replace(original_path, baseline)
        os.replace(reference, destination)
        try:
            _fsync_directory(original_path.parent)
            _fsync_directory(quarantine_dir)
            _append_jsonl_event(quarantine_dir / UNVERIFIED_YAHOO_QUARANTINE_JOURNAL, {
                'contract':'yahoo_quarantined_working_source_v1',
                'timestamp_utc':datetime.now(timezone.utc).isoformat(),
                'code':record.code, 'yahoo_symbol':record.yahoo_symbol,
                'original_path':str(original_path), 'quarantine_path':str(destination),
                'source_byte_lineage':lineage,
                'preserved_baseline':str(baseline) if baseline else None,
                'precheck_status':precheck_status, 'reason':reason})
        except BaseException:
            os.replace(destination, reference)
            if baseline is not None:
                os.replace(baseline, original_path)
            _fsync_directory(original_path.parent)
            raise
        return destination
    quarantine_dir = output_dir / UNVERIFIED_YAHOO_QUARANTINE_DIR
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    original_stat = original_path.stat()
    if original_stat.st_dev != quarantine_dir.stat().st_dev:
        raise OSError(
            "Yahoo quarantine must be on the same filesystem as the active input"
        )
    digest = _sha256_file(original_path)
    timestamp = datetime.now(timezone.utc).isoformat()
    unique_token = f"{time.time_ns()}.{os.getpid()}"
    quarantine_path = quarantine_dir / (
        f"{original_path.stem}.{digest[:16]}.{unique_token}{original_path.suffix}"
    )
    while path_exists(quarantine_path):
        unique_token = f"{time.time_ns()}.{os.getpid()}"
        quarantine_path = quarantine_dir / (
            f"{original_path.stem}.{digest[:16]}.{unique_token}{original_path.suffix}"
        )

    os.replace(original_path, quarantine_path)
    _fsync_directory(original_path.parent)
    _fsync_directory(quarantine_dir)
    event = {
        "timestamp_utc": timestamp,
        "code": record.code,
        "yahoo_symbol": record.yahoo_symbol,
        "original_path": str(original_path),
        "quarantine_path": str(quarantine_path),
        "sha256": digest,
        "bytes": int(original_stat.st_size),
        "precheck_status": precheck_status,
        "reason": reason,
    }
    journal_path = quarantine_dir / UNVERIFIED_YAHOO_QUARANTINE_JOURNAL
    try:
        _append_jsonl_event(journal_path, event)
        _fsync_directory(quarantine_dir)
    except BaseException:
        if not path_exists(original_path) and path_exists(quarantine_path):
            os.replace(quarantine_path, original_path)
            _fsync_directory(original_path.parent)
            _fsync_directory(quarantine_dir)
        raise
    return quarantine_path


def _write_feature_parquet_atomic(
    frame: object,
    output_path: Path,
    *,
    asset_class: str,
    requested_end_date: str,
    requested_start_date: str | None = None,
    source: str = "yahoo",
) -> tuple[str | None, str | None]:
    frame = _canonicalize_feature_frame(
        frame,
        keep_zero_volume=asset_class != "forex",
        daily=asset_class != "crypto",
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    first_date, last_date = _frame_date_bounds(frame)
    if pa is not None and pq is not None:
        table = _prepare_arrow_table_for_write(frame)
        metadata = dict(table.schema.metadata or {})
        metadata.update(
            {
                PARQUET_META_SOURCE_KEY: str(source).encode("utf-8"),
                PARQUET_META_ASSET_CLASS_KEY: asset_class.encode("utf-8"),
                PARQUET_META_REQUESTED_END_KEY: requested_end_date.encode("utf-8"),
                PARQUET_META_CHECKED_THROUGH_KEY: requested_end_date.encode("utf-8"),
                PARQUET_META_WRITE_TS_UTC_KEY: (
                    datetime.now(timezone.utc)
                    .replace(microsecond=0)
                    .isoformat()
                    .encode("utf-8")
                ),
            }
        )
        if source == "yahoo":
            contract = acquisition_contract(asset_class)
            metadata[PARQUET_META_ACQUISITION_VERSION_KEY] = str(
                contract["version"]
            ).encode("utf-8")
            metadata[PARQUET_META_ACQUISITION_FINGERPRINT_KEY] = str(
                contract["fingerprint"]
            ).encode("utf-8")
        if requested_start_date is not None:
            metadata[PARQUET_META_REQUESTED_START_KEY] = requested_start_date.encode(
                "utf-8"
            )
        if first_date is not None:
            metadata[PARQUET_META_FIRST_DATE_KEY] = first_date.encode("utf-8")
        if last_date is not None:
            metadata[PARQUET_META_LAST_DATE_KEY] = last_date.encode("utf-8")
        table = table.replace_schema_metadata(metadata)
        write_working_parquet(output_path, table)
    else:
        raise RuntimeError("writing parquet requires pyarrow")
    return first_date, last_date


class PrecheckTimeoutError(TimeoutError):
    pass


def _precheck_worker_main(conn) -> None:
    try:
        while True:
            payload = conn.recv()
            if payload is None:
                break

            output_path = Path(payload)
            try:
                result = _load_existing_file_info(output_path)
                conn.send(("ok", result))
            except Exception as exc:
                conn.send(("err", str(exc)))
    finally:
        conn.close()


class PrecheckLoader:
    def __init__(self) -> None:
        # Use spawn unconditionally to avoid fork-from-thread deadlocks when asset_workers > 1.
        self._ctx = mp.get_context("spawn")
        self._parent_conn = None
        self._process = None
        self._start()

    def _start(self) -> None:
        parent_conn, child_conn = self._ctx.Pipe(duplex=True)
        process = self._ctx.Process(target=_precheck_worker_main, args=(child_conn,), daemon=True)
        process.start()
        child_conn.close()
        self._parent_conn = parent_conn
        self._process = process

    def _restart(self) -> None:
        self.close()
        self._start()

    def load_with_timeout(self, output_path: Path, timeout_seconds: int) -> ExistingFileInfo:
        if timeout_seconds <= 0:
            return _load_existing_file_info(output_path)

        if self._process is None or not self._process.is_alive():
            self._restart()

        assert self._parent_conn is not None
        try:
            self._parent_conn.send(str(output_path))
        except Exception:
            self._restart()
            assert self._parent_conn is not None
            self._parent_conn.send(str(output_path))
        if not self._parent_conn.poll(timeout_seconds):
            self._restart()
            raise PrecheckTimeoutError(f"precheck timed out after {timeout_seconds}s")

        try:
            status, payload = self._parent_conn.recv()
        except Exception:
            self._restart()
            raise RuntimeError("precheck worker pipe broken; worker restarted")
        if status == "ok":
            return payload

        raise RuntimeError(str(payload))

    def close(self) -> None:
        if self._parent_conn is not None:
            try:
                self._parent_conn.send(None)
            except Exception:
                pass
            try:
                self._parent_conn.close()
            except Exception:
                pass
            self._parent_conn = None

        if self._process is not None:
            if self._process.is_alive():
                self._process.terminate()
            self._process.join(timeout=1)
            self._process = None


def _yahoo_frame_to_polars(frame: object) -> object:
    _require_polars()
    if isinstance(frame, pl.DataFrame):
        return frame
    if frame is None:
        return _empty_feature_frame()
    if isinstance(frame, dict) or isinstance(frame, list):
        return pl.DataFrame(frame)
    if hasattr(frame, "to_arrow"):
        return pl.from_arrow(frame.to_arrow())
    raise TypeError(f"Unsupported Yahoo frame type for Polars conversion: {type(frame).__name__}")


def _canonicalize_feature_frame(
    frame: object,
    *,
    keep_zero_volume: bool = True,
    daily: bool = True,
) -> object:
    _require_polars()
    if frame.is_empty():
        return _empty_feature_frame()
    if "date" not in frame.columns:
        return _empty_feature_frame()

    extra_columns = [column for column in frame.columns if column not in set(BASE_OUTPUT_COLUMNS)]
    ordered_columns = [column for column in BASE_OUTPUT_COLUMNS if column in frame.columns] + extra_columns
    normalized = frame.select(ordered_columns)
    numeric_columns = [column for column in normalized.columns if column != "date"]
    date_expression = _datetime_expression(normalized)
    if daily:
        # Yahoo's daily endpoints have emitted the same trading session with
        # both midnight and exchange-close timestamps across API generations.
        # A daily bar is keyed by session date, not wall-clock time; normalize
        # before deduplication so incremental merges cannot create two returns
        # for one market session.
        date_expression = (
            date_expression.cast(pl.Date, strict=False)
            .cast(pl.Datetime("us"), strict=False)
            .alias("date")
        )
    expressions = [date_expression]
    expressions.extend(
        pl.col(column).cast(pl.Float64, strict=False).fill_nan(None).alias(column)
        for column in numeric_columns
    )
    normalized = (
        normalized.with_columns(expressions)
        .drop_nulls(["date", "close"] if "close" in normalized.columns else ["date"])
        .sort("date")
        .unique(subset=["date"], keep="last", maintain_order=True)
        .sort("date")
    )

    empty_extra_columns = [
        column
        for column in normalized.columns
        if column not in set(BASE_OUTPUT_COLUMNS)
        and bool(normalized.select(pl.col(column).is_null().all()).item())
    ]
    if empty_extra_columns:
        normalized = normalized.drop(empty_extra_columns)

    if not keep_zero_volume and "Trading_Volume" in normalized.columns:
        all_zero_or_null = bool(
            normalized.select(pl.col("Trading_Volume").fill_null(0).eq(0).all()).item()
        )
        if all_zero_or_null:
            normalized = normalized.drop("Trading_Volume")

    ordered_columns = [column for column in BASE_OUTPUT_COLUMNS if column in normalized.columns] + [
        column for column in normalized.columns if column not in set(BASE_OUTPUT_COLUMNS)
    ]
    return normalized.select(ordered_columns)


def _normalize_download_frame(
    frame: object,
    *,
    keep_zero_volume: bool = True,
    daily: bool = True,
) -> object:
    raw = _yahoo_frame_to_polars(frame)
    if raw.is_empty():
        return _empty_feature_frame()

    rename_map = {
        "Date": "date",
        "Datetime": "date",
        "index": "date",
        "Open": "open",
        "High": "max",
        "Low": "min",
        "Close": "close",
        "Adj Close": "adjclose",
        "AdjClose": "adjclose",
        "Volume": "Trading_Volume",
    }
    renamed = raw.rename({source: target for source, target in rename_map.items() if source in raw.columns})
    return _canonicalize_feature_frame(
        renamed,
        keep_zero_volume=keep_zero_volume,
        daily=daily,
    )


def _merge_feature_frames(
    existing_frame: object,
    fresh_frame: object,
    *,
    keep_zero_volume: bool = True,
    daily: bool = True,
) -> object:
    _require_polars()
    merged = pl.concat([existing_frame, fresh_frame], how="diagonal_relaxed")
    return _canonicalize_feature_frame(
        merged,
        keep_zero_volume=keep_zero_volume,
        daily=daily,
    )


def _frame_matches_expected_interval(frame: object, expected_seconds: int) -> bool:
    _require_polars()
    if frame.is_empty() or "date" not in frame.columns:
        return True

    parsed = (
        frame.select(_datetime_expression(frame))
        .drop_nulls("date")
        .sort("date")
    )
    if parsed.height < 3:
        return True

    deltas = (
        parsed.select(pl.col("date").diff().dt.total_seconds().alias("delta"))
        .drop_nulls("delta")
        .filter(pl.col("delta") > 0)
    )
    if deltas.is_empty():
        return True

    median_delta = float(deltas.select(pl.col("delta").median()).item())
    large_gap_share = float(deltas.select(pl.col("delta").ge(12 * 60 * 60).mean()).item())
    if large_gap_share > 0.05:
        return False
    midnight_share = float(
        parsed.select(
            (
                pl.col("date").dt.hour().eq(0)
                & pl.col("date").dt.minute().eq(0)
                & pl.col("date").dt.second().eq(0)
            )
            .mean()
            .alias("midnight_share")
        ).item()
    )
    if midnight_share > 0.95 and median_delta >= 12 * 60 * 60:
        return False
    return median_delta <= expected_seconds * 4


def _normalize_us_yahoo_symbol(symbol: str) -> str:
    return symbol.strip().upper().replace(".", "-")


def _http_get_text(url: str, timeout: int = 30) -> str:
    request = Request(
        url,
        headers={
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/137.0.0.0 Safari/537.36"
            ),
            "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
        },
    )
    with urlopen(request, timeout=timeout) as response:
        raw = response.read()
        charset = response.headers.get_content_charset() or "utf-8"
    try:
        return raw.decode(charset, errors="ignore")
    except LookupError:
        return raw.decode("utf-8", errors="ignore")


def _unix_seconds_for_date_key(value: str) -> int:
    return int(_parse_date(value).replace(tzinfo=timezone.utc).timestamp())


def _chart_exchange_timezone(meta: object) -> tzinfo:
    if not isinstance(meta, dict):
        return timezone.utc

    timezone_name = str(meta.get("exchangeTimezoneName") or "").strip()
    if timezone_name:
        try:
            return ZoneInfo(timezone_name)
        except (ZoneInfoNotFoundError, ValueError):
            pass

    try:
        offset_value = float(meta.get("gmtoffset"))
        if math.isfinite(offset_value):
            offset_seconds = int(offset_value)
            if -24 * 60 * 60 < offset_seconds < 24 * 60 * 60:
                return timezone(timedelta(seconds=offset_seconds))
    except (TypeError, ValueError, OverflowError):
        pass
    return timezone.utc


def _chart_timestamp_to_datetime(
    value: object,
    *,
    exchange_timezone: tzinfo = timezone.utc,
    normalize_daily: bool = False,
) -> datetime | None:
    try:
        parsed = datetime.fromtimestamp(int(value), tz=timezone.utc).astimezone(
            exchange_timezone
        )
    except (TypeError, ValueError, OverflowError, OSError):
        return None
    if normalize_daily:
        return datetime(parsed.year, parsed.month, parsed.day)
    return parsed.replace(tzinfo=None)


def _chart_event_key(
    value: object,
    *,
    exchange_timezone: tzinfo = timezone.utc,
) -> str:
    parsed = _chart_timestamp_to_datetime(
        value,
        exchange_timezone=exchange_timezone,
    )
    return parsed.date().isoformat() if parsed is not None else ""


def _download_yahoo_chart_frame(
    *,
    symbol: str,
    start_date: str,
    end_date_exclusive: str,
    interval: str,
    timeout: int = 20,
    session: object | None = None,
    verify_crypto_identity: bool = False,
) -> object:
    _require_polars()
    period1 = _unix_seconds_for_date_key(start_date)
    period2 = _unix_seconds_for_date_key(end_date_exclusive)
    query = urlencode(
        {
            "period1": str(period1),
            "period2": str(period2),
            "interval": interval,
            "events": "div,splits",
            "includeAdjustedClose": "true",
        }
    )
    host = "query2.finance.yahoo.com" if session is not None else "query1.finance.yahoo.com"
    url = f"https://{host}/v8/finance/chart/{quote(symbol, safe='')}?{query}"
    if session is None:
        payload = json.loads(_http_get_text(url, timeout=timeout))
    else:
        response = session.get(url, timeout=timeout)
        status_code = int(getattr(response, "status_code", 0) or 0)
        try:
            payload = response.json()
        except Exception as exc:
            if status_code >= 400:
                raise HTTPError(url, status_code, str(exc), None, None) from exc
            raise json.JSONDecodeError(
                "Yahoo chart session returned invalid JSON",
                str(getattr(response, "text", "")),
                0,
            ) from exc
        if status_code >= 400:
            chart_error = payload.get("chart", {}).get("error") if isinstance(payload, dict) else None
            description = (
                chart_error.get("description")
                if isinstance(chart_error, dict)
                else str(chart_error or f"HTTP {status_code}")
            )
            raise HTTPError(url, status_code, description, None, None)
    chart = payload.get("chart") or {}
    error = chart.get("error")
    if error:
        description = error.get("description") if isinstance(error, dict) else str(error)
        raise RuntimeError(description or "Yahoo chart API returned an error")
    result = (chart.get("result") or [None])[0]
    if not result:
        return _empty_feature_frame()

    meta = result.get("meta") or {}
    if verify_crypto_identity and (
        not isinstance(meta, dict) or meta.get("symbol") != symbol or meta.get("instrumentType") != "CRYPTOCURRENCY"
        or meta.get("currency") != "USD" or meta.get("dataGranularity") != interval
    ):
        raise ValueError("Yahoo chart identity, currency or interval differs")
    exchange_tz = _chart_exchange_timezone(meta)
    normalize_daily = interval == "1d"
    timestamps = list(result.get("timestamp") or [])
    indicators = result.get("indicators") or {}
    quote_rows = indicators.get("quote") or []
    quote_row = quote_rows[0] if quote_rows else {}
    adj_rows = indicators.get("adjclose") or []
    adj_row = adj_rows[0] if adj_rows else {}
    open_values = list(quote_row.get("open") or [])
    high_values = list(quote_row.get("high") or [])
    low_values = list(quote_row.get("low") or [])
    close_values = list(quote_row.get("close") or [])
    volume_values = list(quote_row.get("volume") or [])
    adjclose_values = list(adj_row.get("adjclose") or close_values)

    events = result.get("events") or {}
    dividends_by_date: dict[str, float] = {}
    for item in (events.get("dividends") or {}).values():
        key = _chart_event_key(
            item.get("date"),
            exchange_timezone=exchange_tz,
        )
        if key:
            dividends_by_date[key] = float(item.get("amount") or 0.0)
    splits_by_date: dict[str, float] = {}
    for item in (events.get("splits") or {}).values():
        key = _chart_event_key(
            item.get("date"),
            exchange_timezone=exchange_tz,
        )
        numerator = float(item.get("numerator") or 0.0)
        denominator = float(item.get("denominator") or 0.0)
        if key and numerator > 0.0 and denominator > 0.0:
            splits_by_date[key] = numerator / denominator

    def value_at(values: list[object], idx: int) -> object:
        return values[idx] if idx < len(values) else None

    date_column = "Date" if interval == "1d" else "Datetime"
    rows: list[dict[str, object]] = []
    for idx, ts in enumerate(timestamps):
        dt = _chart_timestamp_to_datetime(
            ts,
            exchange_timezone=exchange_tz,
            normalize_daily=normalize_daily,
        )
        if dt is None:
            continue
        key = dt.date().isoformat()
        rows.append(
            {
                date_column: dt,
                "Open": value_at(open_values, idx),
                "High": value_at(high_values, idx),
                "Low": value_at(low_values, idx),
                "Close": value_at(close_values, idx),
                "Adj Close": value_at(adjclose_values, idx),
                "Volume": value_at(volume_values, idx),
                "Dividends": dividends_by_date.get(key, 0.0),
                "Stock Splits": splits_by_date.get(key, 0.0),
            }
        )
    return pl.DataFrame(rows, infer_schema_length=None) if rows else _empty_feature_frame()


def _download_yfinance_frame(
    *,
    symbol: str,
    start_date: str,
    end_date_exclusive: str,
    interval: str,
    timeout: int = 20,
    session: object | None = None,
) -> object:
    try:
        import yfinance as yf
    except ImportError as exc:  # pragma: no cover - fintech environment contract
        raise RuntimeError(
            "Yahoo chart request failed and yfinance fallback is unavailable"
        ) from exc
    # ``yf.download`` logs per-symbol failures and collapses both a genuine
    # no-history result and a provider rate-limit failure to an empty frame.
    # The strict TW fallback must distinguish those outcomes, so use the
    # single-symbol history API with errors surfaced on the installed version.
    frame = _strict_yfinance_history(
        yf, yf.Ticker(symbol, session=session),
        start=start_date,
        end=end_date_exclusive,
        interval=interval,
        actions=True,
        auto_adjust=False,
        timeout=timeout,
    )
    if frame is None or bool(frame.empty):
        return _empty_feature_frame()
    frame = frame.reset_index()
    return pl.from_pandas(frame)


class _HTMLTableRowParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._current_row: list[str] | None = None
        self._current_cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag == "tr":
            self._current_row = []
        elif tag in {"td", "th"} and self._current_row is not None:
            self._current_cell = []

    def handle_data(self, data: str) -> None:
        if self._current_cell is not None:
            self._current_cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"td", "th"} and self._current_row is not None and self._current_cell is not None:
            value = " ".join(part.strip() for part in self._current_cell if part.strip())
            self._current_row.append(value.strip())
            self._current_cell = None
        elif tag == "tr" and self._current_row is not None:
            if any(cell for cell in self._current_row):
                self.rows.append(self._current_row)
            self._current_row = None
            self._current_cell = None


def _read_html_table_rows(url: str, timeout: int = 30) -> list[list[str]]:
    parser = _HTMLTableRowParser()
    parser.feed(_http_get_text(url, timeout=timeout))
    return parser.rows


def _read_csv_frame(source: object, *, separator: str = ",") -> object:
    _require_polars()
    return pl.read_csv(
        source,
        separator=separator,
        infer_schema=False,
        ignore_errors=True,
        truncate_ragged_lines=True,
        missing_utf8_is_empty_string=True,
    ).fill_null("")


def _http_get_json(url: str, timeout: int = 30) -> object:
    text = _http_get_text(url, timeout=timeout)
    return json.loads(text)


def _fetch_with_hard_timeout(fn, *args, timeout: float = 60, **kwargs):
    """Bound caller wait including admission, without an unbounded exit join.

    Python cannot cancel a blocked provider call. Timed-out calls remain daemon
    threads until they return, so cap their number and never let their eventual
    result write a source file. A ThreadPoolExecutor with wait=False still joins
    its non-daemon workers at interpreter exit and is not a hard process bound.
    """
    deadline = time.monotonic() + max(0.0, float(timeout))
    if not _YAHOO_FETCH_INFLIGHT.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise TimeoutError("Yahoo fetch admission timed out")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        _YAHOO_FETCH_INFLIGHT.release()
        raise TimeoutError("Yahoo fetch timed out before start")
    future: Future[object] = Future()

    def run() -> None:
        try:
            future.set_result(fn(*args, **kwargs))
        except BaseException as exc:
            future.set_exception(exc)
        finally:
            _YAHOO_FETCH_INFLIGHT.release()

    worker = threading.Thread(target=run, daemon=True, name="yahoo-bounded-fetch")
    try:
        worker.start()
    except BaseException:
        _YAHOO_FETCH_INFLIGHT.release()
        raise
    return future.result(timeout=max(0.0, deadline - time.monotonic()))


def _extract_tw_codes_from_tables(url: str) -> set[str]:
    codes: set[str] = set()
    try:
        rows = _read_html_table_rows(url)
    except Exception:
        return codes

    for row in rows:
        for value in row:
            for match in TW_GENERIC_CODE_PATTERN.finditer(value):
                codes.add(match.group(1).upper())
    return codes


def _load_tw_delisted_symbols() -> list[SymbolRecord]:
    codes: set[str] = set()
    for url in (*TWSE_DELISTED_SOURCES, *TPEX_DELISTED_SOURCES):
        codes.update(_extract_tw_codes_from_tables(url))

    records: list[SymbolRecord] = []
    for code in sorted(codes):
        records.append(SymbolRecord(code=f"{code}_TW", name=f"{code} (delisted)", market="tw_delisted", yahoo_symbol=f"{code}.TW"))
        records.append(SymbolRecord(code=f"{code}_TWO", name=f"{code} (delisted)", market="tw_delisted", yahoo_symbol=f"{code}.TWO"))
    return records


def _load_tw_delisted_symbols_from_parquet(
    root_value: str | Path | None,
) -> list[SymbolRecord]:
    """Recover the durable official delisted universe from canonical parquet."""

    if root_value in {None, ""} or pl is None:
        return []
    root = Path(root_value)
    specs = (
        (root / "twse_delisted_company.parquet", "TW"),
        (root / "tpex_delisted_company.parquet", "TWO"),
    )
    records: list[SymbolRecord] = []
    seen: set[tuple[str, str]] = set()
    for path, venue in specs:
        if not source_is_file(path):
            continue
        try:
            schema_names = set(pq.read_schema(path).names) if pq is not None else set()
            if not {"symbol", "company_name"} <= schema_names:
                continue
            frame = read_source_parquet(path, columns=["symbol", "company_name"])
        except Exception as exc:
            print(f"[symbols] failed to read official delisted parquet {path}: {exc}")
            continue
        for row in frame.iter_rows(named=True):
            symbol = str(row.get("symbol") or "").strip().upper()
            name = str(row.get("company_name") or symbol).strip() or symbol
            key = (symbol, venue)
            if key in seen or classify_tw_stock_or_etf(symbol) is None:
                continue
            seen.add(key)
            records.append(
                SymbolRecord(
                    code=f"{symbol}_{venue}",
                    name=name,
                    market="tw_delisted",
                    yahoo_symbol=f"{symbol}.{venue}",
                )
            )
    return records


def _record_from_input(asset_class: str, raw_symbol: str) -> SymbolRecord:
    value = raw_symbol.strip()
    if not value:
        raise ValueError("Symbol cannot be empty")

    upper_value = value.upper()
    if asset_class == "tw_stocks":
        delisted_match = re.fullmatch(
            r"(?P<symbol>[0-9A-Z]{4,6})_(?P<venue>TW|TWO)",
            upper_value,
        )
        if delisted_match is not None:
            symbol = delisted_match.group("symbol")
            venue = delisted_match.group("venue")
            return SymbolRecord(
                code=upper_value,
                name=f"{symbol} (delisted)",
                market="tw_delisted",
                yahoo_symbol=f"{symbol}.{venue}",
            )
    if asset_class == "crypto":
        if upper_value.endswith("-USD"):
            yahoo_symbol = upper_value
        elif upper_value.endswith("USD") and len(upper_value) > 3:
            yahoo_symbol = f"{upper_value[:-3]}-USD"
        else:
            yahoo_symbol = f"{upper_value}-USD"
        code = yahoo_symbol.replace("-", "")
        return SymbolRecord(code=code, name=code, market=asset_class, yahoo_symbol=yahoo_symbol)
    if asset_class == "forex":
        yahoo_symbol = upper_value if upper_value.endswith("=X") else f"{upper_value}=X"
        code = yahoo_symbol.replace("=X", "")
        return SymbolRecord(code=code, name=code, market=asset_class, yahoo_symbol=yahoo_symbol)
    if asset_class == "tw_stocks":
        if upper_value.endswith(".TW") or upper_value.endswith(".TWO"):
            code = upper_value.split(".", maxsplit=1)[0]
            return SymbolRecord(code=code, name=code, market=asset_class, yahoo_symbol=upper_value)
        return SymbolRecord(code=upper_value, name=upper_value, market=asset_class, yahoo_symbol=f"{upper_value}.TW")

    return SymbolRecord(code=upper_value, name=upper_value, market=asset_class, yahoo_symbol=upper_value)


def _normalize_manifest_record(
    asset_class: str,
    *,
    code: str,
    name: str,
    market: str,
    yahoo_symbol: str,
) -> SymbolRecord:
    if asset_class == "us_stocks" and code.endswith("_DL"):
        base_symbol = code[: -len("_DL")].strip().upper()
        normalized_yahoo_symbol = yahoo_symbol.strip().upper()
        if not normalized_yahoo_symbol or normalized_yahoo_symbol.endswith("_DL"):
            normalized_yahoo_symbol = base_symbol
        normalized_yahoo_symbol = _normalize_us_yahoo_symbol(normalized_yahoo_symbol)
        if "_" in normalized_yahoo_symbol:
            normalized_yahoo_symbol = _normalize_us_yahoo_symbol(base_symbol)
        return SymbolRecord(
            code=code,
            name=name,
            market="us_delisted",
            yahoo_symbol=normalized_yahoo_symbol,
        )
    return SymbolRecord(code=code, name=name, market=market, yahoo_symbol=yahoo_symbol)


def _record_from_local_code(asset_class: str, code: str) -> SymbolRecord:
    normalized = code.strip().upper()
    if asset_class == "us_stocks" and normalized.endswith("_DL"):
        return _normalize_manifest_record(
            asset_class,
            code=normalized,
            name=normalized,
            market=asset_class,
            yahoo_symbol=normalized,
        )
    if asset_class == "tw_stocks" and TW_GENERIC_CODE_PATTERN.fullmatch(normalized):
        record = SymbolRecord(
            code=normalized,
            name=normalized,
            market=asset_class,
            yahoo_symbol=f"{normalized}.TW,{normalized}.TWO",
        )
        if not _is_supported_tw_active_record(record):
            raise ValueError(f"Unsupported tw_stocks local code: {normalized}")
        return record
    return _record_from_input(asset_class, normalized)


def _candidate_symbols_for_record(asset_class: str, record: SymbolRecord) -> list[str]:
    candidates = [symbol.strip() for symbol in YAHOO_SYMBOL_SPLIT_PATTERN.split(record.yahoo_symbol.strip()) if symbol.strip()]
    if not candidates:
        candidates = [record.yahoo_symbol.strip()]

    if asset_class == "forex":
        forex_candidates = [symbol.upper() for symbol in candidates if FOREX_TICKER_PATTERN.match(symbol.upper())]
        for symbol in forex_candidates:
            pair = symbol.replace("=X", "")
            if len(pair) != 6:
                continue
            inverse = f"{pair[3:]}{pair[:3]}=X"
            if inverse not in candidates:
                candidates.append(inverse)

    return candidates


def _available_candidate_symbols(
    asset_class: str,
    record: SymbolRecord,
    blacklist_symbols: set[str] | None,
) -> list[str]:
    candidates = _candidate_symbols_for_record(asset_class, record)
    if blacklist_symbols is None:
        return candidates
    return [symbol for symbol in candidates if symbol.upper() not in blacklist_symbols]


def _all_candidate_symbols_blacklisted(
    asset_class: str,
    record: SymbolRecord,
    blacklist_symbols: set[str],
) -> bool:
    candidates = _candidate_symbols_for_record(asset_class, record)
    return bool(candidates) and not _available_candidate_symbols(asset_class, record, blacklist_symbols)


def _is_delisted_record(record: SymbolRecord) -> bool:
    return "delisted" in record.market.lower()


def _skip_status_for_unavailable_record(record: SymbolRecord) -> str:
    return "delisted_skip" if _is_delisted_record(record) else "not_found_skip"


def _delisted_market_for_asset(asset_class: str) -> str:
    if asset_class == "tw_stocks":
        return "tw_delisted"
    if asset_class == "us_stocks":
        return "us_delisted"
    return f"{asset_class}_delisted"


def _candidate_symbol_keys(asset_class: str, record: SymbolRecord) -> set[str]:
    return {symbol.upper() for symbol in _candidate_symbols_for_record(asset_class, record) if symbol}


def _record_overlaps_symbols(asset_class: str, record: SymbolRecord, symbols: set[str]) -> bool:
    return bool(_candidate_symbol_keys(asset_class, record) & symbols)


def _is_delisted_archive_record(record: SymbolRecord) -> bool:
    return record.code.upper().endswith(("_DL", "_TW", "_TWO"))


def _with_market(record: SymbolRecord, market: str) -> SymbolRecord:
    if record.market == market:
        return record
    return SymbolRecord(code=record.code, name=record.name, market=market, yahoo_symbol=record.yahoo_symbol)


def _is_supported_tw_active_record(record: SymbolRecord) -> bool:
    code = record.code.strip().upper()
    name = record.name.strip()
    if classify_tw_stock_or_etf(code) is None:
        return False
    if not TW_SUPPORTED_ACTIVE_CODE_PATTERN.fullmatch(code):
        return False
    return not TW_EXCLUDED_ACTIVE_NAME_PATTERN.search(name)


def _tw_record_exclusion_reason(record: SymbolRecord) -> str | None:
    code = record.code.strip().upper()
    for suffix in ("_TWO", "_TW"):
        if code.endswith(suffix):
            code = code[: -len(suffix)]
            break
    if classify_tw_stock_or_etf(code) is None:
        return TW_SECURITY_CLASSIFIER_EXCLUSION_REASON
    if not _is_delisted_record(record) and not _is_supported_tw_active_record(record):
        return TW_ACTIVE_SECURITY_EXCLUSION_REASON
    return None


def _filter_tw_records_for_supported_universe(
    records: list[SymbolRecord],
    *,
    excluded_records: list[ExcludedSymbolRecord] | None = None,
) -> list[SymbolRecord]:
    filtered: list[SymbolRecord] = []
    for record in records:
        reason = _tw_record_exclusion_reason(record)
        if reason is None:
            filtered.append(record)
            continue
        if excluded_records is not None:
            excluded_records.append(
                ExcludedSymbolRecord(
                    code=record.code,
                    name=record.name,
                    market=record.market,
                    yahoo_symbol=record.yahoo_symbol,
                    reason=reason,
                )
            )
    return filtered


def _filter_us_records_for_broker_tradable_universe(records: list[SymbolRecord]) -> list[SymbolRecord]:
    return [
        record
        for record in records
        if is_us_broker_tradable_security(record.code, record.name, record.market)
    ]


def _enrich_us_symbol_names(
    records: list[SymbolRecord], references: list[SymbolRecord],
) -> list[SymbolRecord]:
    """Fill missing descriptions by exact code without changing symbol identity."""
    descriptions: dict[str, str] = {}
    for reference in references:
        if reference.name.strip().upper() not in {
            "", reference.code.upper(), reference.yahoo_symbol.upper()
        }:
            descriptions.setdefault(reference.code, reference.name)
    enriched: list[SymbolRecord] = []
    for record in records:
        name = descriptions.get(record.code)
        if name is not None and record.name.strip().upper() in {
            "", record.code.upper(), record.yahoo_symbol.upper()
        }:
            record = SymbolRecord(
                code=record.code, name=name,
                market=record.market, yahoo_symbol=record.yahoo_symbol,
            )
        enriched.append(record)
    return enriched


def _filter_records_for_supported_universe(asset_class: str, records: list[SymbolRecord]) -> list[SymbolRecord]:
    if asset_class == "tw_stocks":
        return _filter_tw_records_for_supported_universe(records)
    if asset_class == "us_stocks":
        return _filter_us_records_for_broker_tradable_universe(records)
    return records


def _apply_daily_listing_state(
    asset_class: str,
    records: list[SymbolRecord],
    active_symbols: set[str],
    delisted_symbols: set[str],
) -> list[SymbolRecord]:
    if asset_class not in {"tw_stocks", "us_stocks"} or (not active_symbols and not delisted_symbols):
        return records

    delisted_market = _delisted_market_for_asset(asset_class)
    updated: list[SymbolRecord] = []
    for record in records:
        overlaps_active = _record_overlaps_symbols(asset_class, record, active_symbols)
        overlaps_delisted = _record_overlaps_symbols(asset_class, record, delisted_symbols)
        if _is_delisted_record(record):
            if overlaps_active and not _is_delisted_archive_record(record):
                updated.append(_with_market(record, asset_class))
            else:
                updated.append(record)
        elif overlaps_delisted and not overlaps_active:
            updated.append(_with_market(record, delisted_market))
        else:
            updated.append(record)
    return updated


def _captured_indicates_unavailable(captured: str) -> bool:
    return any(trigger in captured for trigger in UNAVAILABLE_TRIGGER_TEXTS)


def _history_request_windows(start: str, end_exclusive: str, interval: str):
    """Cover the original range with disjoint, longest supported daily requests."""
    left = _parse_date(start).date()
    right = _parse_date(end_exclusive).date()
    if interval != "1d" or (right - left).days <= YAHOO_DAILY_MAX_REQUEST_DAYS:
        yield start, end_exclusive
        return
    while right > left:
        boundary = max(left, right - timedelta(days=YAHOO_DAILY_MAX_REQUEST_DAYS))
        yield boundary.isoformat(), right.isoformat()
        right = boundary


def _load_tw_symbols_from_local_manifest() -> list[SymbolRecord]:
    manifest_path = Path("data_parquet") / "symbols.csv"
    if not path_exists(manifest_path):
        return []

    frame = _read_csv_frame(manifest_path)
    required_columns = {"code", "name", "market", "yahoo_symbol"}
    if not required_columns.issubset(frame.columns):
        return []

    records: list[SymbolRecord] = []
    for row in frame.iter_rows(named=True):
        code = str(row.get("code", "")).strip().upper()
        yahoo_symbol = str(row.get("yahoo_symbol", "")).strip().upper()
        if not code or not yahoo_symbol:
            continue
        records.append(
            SymbolRecord(
                code=code,
                name=str(row.get("name", code)).strip() or code,
                market=str(row.get("market", "tw_stocks")).strip() or "tw_stocks",
                yahoo_symbol=yahoo_symbol,
            )
        )
    return records


def _load_tw_symbols_from_local_parquet() -> list[SymbolRecord]:
    data_dir = Path("data_parquet")
    if not path_exists(data_dir):
        return []

    records: list[SymbolRecord] = []
    seen_codes: set[str] = set()
    suffix = "_features.parquet"
    for output_path in sorted(data_dir.glob(f"*{suffix}")):
        code = source_name(output_path)[: -len(suffix)].strip().upper()
        if not code or code in seen_codes or not TW_GENERIC_CODE_PATTERN.fullmatch(code):
            continue
        record = SymbolRecord(
            code=code,
            name=code,
            market="tw_stocks",
            yahoo_symbol=f"{code}.TW,{code}.TWO",
        )
        if not _is_supported_tw_active_record(record):
            continue
        seen_codes.add(code)
        records.append(record)
    return records


def _parse_tw_exchange_rows(rows: list[list[str]], market: str) -> list[SymbolRecord]:
    """Shared official ISIN stock/ETF scope, never a local historical union."""
    records: list[SymbolRecord] = []
    seen_codes: set[str] = set()
    section_labels = set().union(*TW_INCLUDED_SECTION_LABELS.values())
    suffix = TWSE_SOURCES[market][1]
    # Keep the established section/type/name policy exactly the same for the
    # historical downloader and the current-session official registry.
    current_section: str | None = None
    for row in rows:
        values = [str(value).strip() for value in row]
        nonempty = [value for value in values if value]
        if nonempty and (
            (len(set(nonempty)) == 1 and len(nonempty) >= 3)
            or (len(nonempty) == 1 and nonempty[0] in section_labels)
        ):
            current_section = nonempty[0]
            continue
        if current_section not in TW_INCLUDED_SECTION_LABELS.get(market, set()):
            continue
        if len(values) < 4:
            continue
        raw_value = values[0]
        market_value = values[3]
        if market == "listed" and market_value != "上市":
            continue
        if market == "otc" and market_value != "上櫃":
            continue
        match = TWSE_CODE_NAME_PATTERN.match(raw_value)
        if not match:
            continue
        code = match.group("code").upper()
        name = match.group("name").strip()
        if code in seen_codes:
            continue
        record = SymbolRecord(code=code, name=name, market=market,
                              yahoo_symbol=f"{code}{suffix}")
        if not _is_supported_tw_active_record(record):
            continue
        seen_codes.add(code)
        records.append(record)
    return records


def _load_tw_symbols_from_exchange() -> list[SymbolRecord]:
    records: list[SymbolRecord] = []
    seen: set[str] = set()
    for market, (url, _suffix) in TWSE_SOURCES.items():
        for record in _parse_tw_exchange_rows(_read_html_table_rows(url), market):
            if record.code not in seen:
                seen.add(record.code)
                records.append(record)
    return records


def _load_us_symbols_from_web(timeout: int = 60) -> list[SymbolRecord]:
    records: list[SymbolRecord] = []
    seen: set[str] = set()

    nasdaq_url, other_url = US_SYMBOL_SOURCES
    nasdaq = _read_csv_frame(io.StringIO(_http_get_text(nasdaq_url, timeout=timeout)), separator="|")
    other = _read_csv_frame(io.StringIO(_http_get_text(other_url, timeout=timeout)), separator="|")

    for frame, symbol_col, name_col, test_issue_col in (
        (nasdaq, "Symbol", "Security Name", "Test Issue"),
        (other, "ACT Symbol", "Security Name", "Test Issue"),
    ):
        if symbol_col not in frame.columns:
            continue

        for row in frame.iter_rows(named=True):
            raw_symbol = str(row.get(symbol_col, "")).strip().upper()
            if not raw_symbol:
                continue
            if raw_symbol in {"FILE CREATION TIME", "SYMBOL"}:
                continue
            if test_issue_col in frame.columns:
                test_issue = str(row.get(test_issue_col, "")).strip().upper()
                if test_issue == "Y":
                    continue
            if not US_VALID_SYMBOL_PATTERN.match(raw_symbol):
                continue

            yahoo_symbol = _normalize_us_yahoo_symbol(raw_symbol)
            if yahoo_symbol in seen:
                continue
            seen.add(yahoo_symbol)
            name = str(row.get(name_col, "")).strip() or yahoo_symbol
            records.append(SymbolRecord(code=yahoo_symbol, name=name, market="us_stocks", yahoo_symbol=yahoo_symbol))
    return records


def _load_us_delisted_from_alpha_vantage(api_key: str, timeout: int = 60) -> list[SymbolRecord]:
    if not api_key:
        return []

    query = urlencode({"function": "LISTING_STATUS", "state": "delisted", "apikey": api_key})
    url = f"{ALPHA_VANTAGE_LISTING_STATUS_URL}?{query}"
    frame = _read_csv_frame(io.StringIO(_http_get_text(url, timeout=timeout)))
    if "symbol" not in frame.columns:
        return []

    records: list[SymbolRecord] = []
    for row in frame.iter_rows(named=True):
        symbol = str(row.get("symbol", "")).strip().upper()
        if not symbol or not US_VALID_SYMBOL_PATTERN.match(symbol):
            continue
        yahoo_symbol = _normalize_us_yahoo_symbol(symbol)
        name = str(row.get("name", yahoo_symbol)).strip() or yahoo_symbol
        records.append(SymbolRecord(code=f"{yahoo_symbol}_DL", name=name, market="us_delisted", yahoo_symbol=yahoo_symbol))
    return records


def _load_crypto_symbols_from_coingecko() -> list[SymbolRecord]:
    payload = _http_get_json(COINGECKO_COINS_LIST_URL)
    if not isinstance(payload, list):
        return []

    records: list[SymbolRecord] = []
    seen_codes: set[str] = set()
    for item in payload:
        if not isinstance(item, dict):
            continue
        symbol = str(item.get("symbol", "")).strip().lower()
        if not CRYPTO_SYMBOL_PATTERN.match(symbol):
            continue
        upper_symbol = symbol.upper()
        code = f"{upper_symbol}USD"
        if code in seen_codes:
            continue
        seen_codes.add(code)
        name = str(item.get("name", upper_symbol)).strip() or upper_symbol
        records.append(SymbolRecord(code=code, name=name, market="crypto", yahoo_symbol=f"{upper_symbol}-USD"))
    return records


def _load_forex_symbols_from_yahoo_page(max_retries: int = 3) -> list[SymbolRecord]:
    last_error: Exception | None = None
    for attempt in range(max(1, max_retries)):
        try:
            text = _http_get_text(YAHOO_CURRENCIES_URL)
            matches = sorted(set(FOREX_YAHOO_SYMBOL_PATTERN.findall(text)))
            records: list[SymbolRecord] = []
            for yahoo_symbol in matches:
                code = yahoo_symbol.replace("=X", "")
                records.append(SymbolRecord(code=code, name=code, market="forex", yahoo_symbol=yahoo_symbol))
            if records:
                return records
            last_error = RuntimeError("Yahoo currencies page returned no forex symbols.")
        except (HTTPError, URLError, TimeoutError, ValueError) as exc:
            last_error = exc
            if attempt < max_retries - 1:
                time.sleep(1.2 * (attempt + 1))
                continue
            break

    if last_error is None:
        raise RuntimeError("Failed to load forex symbols from Yahoo currencies page.")
    raise RuntimeError(str(last_error))


def _load_symbols_from_file(asset_class: str, file_path: str) -> list[SymbolRecord]:
    records: list[SymbolRecord] = []
    with Path(file_path).open("r", encoding="utf-8") as handle:
        for line in handle:
            value = line.strip()
            if not value or value.startswith("#"):
                continue
            records.append(_record_from_input(asset_class, value))
    return records


def _load_cached_symbols_from_manifest(manifest_path: Path, asset_class: str) -> list[SymbolRecord]:
    if not path_exists(manifest_path):
        return []

    try:
        frame = _read_csv_frame(manifest_path)
    except Exception:
        return []

    if "yahoo_symbol" not in frame.columns:
        return []

    records: list[SymbolRecord] = []
    for row in frame.iter_rows(named=True):
        yahoo_symbol = str(row.get("yahoo_symbol", "")).strip().upper()
        if not FOREX_TICKER_PATTERN.match(yahoo_symbol):
            continue
        code = str(row.get("code", "")).strip().upper() or yahoo_symbol.replace("=X", "")
        name = str(row.get("name", code)).strip() or code
        market = str(row.get("market", asset_class)).strip() or asset_class
        records.append(SymbolRecord(code=code, name=name, market=market, yahoo_symbol=yahoo_symbol))
    return records


def _load_cached_symbols_from_whitelist(whitelist_path: Path, asset_class: str) -> list[SymbolRecord]:
    if not path_exists(whitelist_path):
        return []

    records: list[SymbolRecord] = []
    with whitelist_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            yahoo_symbol = line.strip().upper()
            if not FOREX_TICKER_PATTERN.match(yahoo_symbol):
                continue
            code = yahoo_symbol.replace("=X", "")
            records.append(SymbolRecord(code=code, name=code, market=asset_class, yahoo_symbol=yahoo_symbol))
    return records


def _load_forex_expanded_fallback() -> list[SymbolRecord]:
    records: list[SymbolRecord] = []
    for yahoo_symbol in FOREX_EXPANDED_FALLBACK_YAHOO_SYMBOLS:
        code = yahoo_symbol.replace("=X", "")
        records.append(SymbolRecord(code=code, name=code, market="forex", yahoo_symbol=yahoo_symbol))
    return records


def _load_local_tracked_records(asset_class: str, output_dir: Path, cached: list[SymbolRecord]) -> list[SymbolRecord]:
    """For incremental updates, prefer symbols that are already tracked locally.

    This avoids reprocessing huge historical universes from stale manifests.
    """
    by_code = {record.code: record for record in cached}
    records: list[SymbolRecord] = []
    seen_codes: set[str] = set()

    for output_path in discover_sources(output_dir, '*_features.parquet'):
        suffix = "_features.parquet"
        if not source_name(output_path).endswith(suffix):
            continue
        code = source_name(output_path)[: -len(suffix)].strip().upper()
        if not code or code in seen_codes:
            continue
        cached_record = by_code.get(code)
        if cached_record is not None:
            records.append(cached_record)
        else:
            if asset_class == "forex":
                # data_yahoo/forex may contain Frankfurter cross-rate files
                # from older daily scripts; do not treat them as Yahoo tickers.
                continue
            try:
                records.append(_record_from_local_code(asset_class, code))
            except Exception:
                continue
        seen_codes.add(code)

    whitelist_symbols = _load_whitelist(_whitelist_file_path(output_dir))
    for yahoo_symbol in sorted(whitelist_symbols):
        try:
            record = _record_from_input(asset_class, yahoo_symbol)
        except Exception:
            continue
        if record.code in seen_codes:
            continue
        cached_record = by_code.get(record.code)
        records.append(cached_record if cached_record is not None else record)
        seen_codes.add(record.code)

    if asset_class == "us_stocks":
        # Excluded local files remain preserved, but must not re-enter the
        # stock/ETF schedule merely because an old manifest lost their names.
        records = _enrich_us_symbol_names(records, _load_repo_symbol_fallback(asset_class))
    return records


def _records_from_defaults(asset_class: str) -> list[SymbolRecord]:
    default_items = DEFAULT_SYMBOLS.get(asset_class)
    if not default_items:
        return []
    return [
        SymbolRecord(code=code, name=name, market=asset_class, yahoo_symbol=yahoo_symbol)
        for code, name, yahoo_symbol in default_items
    ]


def _load_repo_symbol_fallback(asset_class: str) -> list[SymbolRecord]:
    manifest_path = FALLBACK_SYMBOL_MANIFESTS.get(asset_class)
    if manifest_path is None:
        return []
    return _load_symbols_from_manifest_csv(manifest_path, asset_class)


def _resolve_cached_manifest(output_dir: Path, asset_class: str) -> list[SymbolRecord]:
    records = _load_symbols_from_manifest_csv(output_dir / "symbols.csv", asset_class)
    if asset_class == "us_stocks":
        records = _enrich_us_symbol_names(records, _load_repo_symbol_fallback(asset_class))
    return records


def _asset_output_is_bootstrap_empty(output_dir: Path) -> bool:
    manifest_path = output_dir / "symbols.csv"
    if path_exists(manifest_path):
        return False
    if any(discover_sources(output_dir, '*_features.parquet')):
        return False
    if path_exists(_blacklist_file_path(output_dir)):
        return False
    if path_exists(_whitelist_file_path(output_dir)):
        return False
    return True


def _use_daily_update_cache_if_available(
    asset_class: str,
    args: argparse.Namespace,
    cached: list[SymbolRecord],
    *,
    excluded_records: list[ExcludedSymbolRecord] | None = None,
) -> list[SymbolRecord] | None:
    is_incremental = _is_incremental_mode(args)
    if cached and is_incremental and not getattr(args, "daily_discover_symbols", True):
        records = (
            _filter_tw_records_for_supported_universe(
                cached,
                excluded_records=excluded_records,
            )
            if asset_class == "tw_stocks"
            else _filter_records_for_supported_universe(asset_class, cached)
        )
        pruned = len(cached) - len(records)
        message = f"[symbols] {_mode_label(args)}: cached manifest {asset_class} ({len(records)} symbols, skipping HTTP)"
        if pruned:
            message += f"; pruned {pruned} unsupported records"
        print(message)
        return records
    return None


def _resolve_tw_symbols(
    args: argparse.Namespace,
    cached: list[SymbolRecord],
    *,
    excluded_records: list[ExcludedSymbolRecord] | None = None,
) -> list[SymbolRecord]:
    cached_incremental = _use_daily_update_cache_if_available(
        "tw_stocks",
        args,
        cached,
        excluded_records=excluded_records,
    )
    if cached_incremental is not None:
        return cached_incremental

    records: list[SymbolRecord] = []
    live_records: list[SymbolRecord] = []
    output_dir = _resolve_asset_output_dir(args, "tw_stocks")
    local_manifest_records = _load_tw_symbols_from_local_manifest()
    local_parquet_records = _load_tw_symbols_from_local_parquet()
    repo_fallback_records = _load_repo_symbol_fallback("tw_stocks")
    tracked_output_records = _load_local_tracked_records(
        "tw_stocks",
        output_dir,
        cached,
    )
    # Always load durable official lifecycle evidence when it is available.
    # ``include_tw_delisted`` controls whether venue-specific archive records
    # are added to the Yahoo universe; it must not disable classification of
    # already-tracked generic historical codes.
    official_delisted_lifecycle_records = _load_tw_delisted_symbols_from_parquet(
        getattr(args, "tw_delisted_dir", None)
    )
    official_delisted_records = (
        official_delisted_lifecycle_records if args.include_tw_delisted else []
    )
    try:
        print(f"[symbols] fetching tw_stocks from exchange (timeout=60s)…")
        live_records = _fetch_with_hard_timeout(
            _load_tw_symbols_from_exchange,
            timeout=60,
        )
        records.extend(live_records)
        print(f"[symbols] loaded {len(live_records)} tw_stocks symbols from exchange")
    except Exception as exc:
        if _strict_no_fallback(args):
            raise RuntimeError(
                "Failed to load tw_stocks symbols from exchange; strict_no_fallback=true "
                "so repo/local/cached symbol fallback is disabled."
            ) from exc
        print(f"[symbols] failed to load tw symbols from exchange: {exc}")

    if records:
        # A successful live discovery is only the current active universe. Keep
        # the stable manifest, repository archive, and existing per-symbol files
        # in the scheduled universe so repair cannot erase delisted/historical
        # coverage or introduce survivorship bias. Live rows stay first, so they
        # win duplicate codes during the final stable dedupe.
        records.extend(cached)
        records.extend(repo_fallback_records)
        records.extend(tracked_output_records)
        records.extend(local_manifest_records)
        records.extend(local_parquet_records)
        records.extend(official_delisted_records)
        active_symbol_keys = {
            key
            for record in live_records
            for key in _candidate_symbol_keys("tw_stocks", record)
        }
        delisted_symbol_keys = {
            key
            for record in official_delisted_lifecycle_records
            for key in _candidate_symbol_keys("tw_stocks", record)
        }
        records = _apply_daily_listing_state(
            "tw_stocks",
            records,
            active_symbol_keys,
            delisted_symbol_keys,
        )
        filtered_records = _filter_tw_records_for_supported_universe(
            records,
            excluded_records=excluded_records,
        )
        pruned_count = len(records) - len(filtered_records)
        if pruned_count:
            print(
                f"[symbols] pruned {pruned_count} unsupported tw_stocks records "
                "outside normal broker-tradable stock/ETF universe; "
                f"reason={TW_SECURITY_CLASSIFIER_EXCLUSION_REASON}"
            )
        records = filtered_records
    elif _strict_no_fallback(args):
        raise RuntimeError(
            "Loaded zero tw_stocks symbols from exchange; strict_no_fallback=true "
            "so repo/local/cached symbol fallback is disabled."
        )
    else:
        # Discovery failure must not choose one fallback by precedence and drop
        # the others. Their union is the only stable recovery universe after an
        # interrupted manifest rewrite.
        records = [
            *cached,
            *repo_fallback_records,
            *tracked_output_records,
            *local_manifest_records,
            *local_parquet_records,
            *official_delisted_records,
        ]
        print(
            "[symbols] using unioned tw_stocks fallback universe "
            f"cached={len(cached)} repo={len(repo_fallback_records)} "
            f"tracked={len(tracked_output_records)} "
            f"local_manifest={len(local_manifest_records)} "
            f"local_parquet={len(local_parquet_records)} "
            f"official_delisted={len(official_delisted_records)}"
        )
        records = _filter_tw_records_for_supported_universe(
            records,
            excluded_records=excluded_records,
        )

    discovered_delisted_records: list[SymbolRecord] = []
    if args.include_tw_delisted:
        if official_delisted_records:
            print(
                f"[symbols] loaded {len(official_delisted_records)} TW delisted "
                "venue records from canonical official parquet"
            )
        try:
            discovered_delisted_records = _fetch_with_hard_timeout(
                _load_tw_delisted_symbols,
                timeout=60,
            )
            records.extend(discovered_delisted_records)
        except Exception as exc:
            print(f"[symbols] failed to load tw delisted list: {exc}")
    # Cached manifests predate listing-state tracking and can label an old,
    # now-delisted plain code as active.  Reconcile by provider symbol before
    # the final dedupe: current exchange discovery wins if a code was reused;
    # otherwise durable official/scraped delisting evidence wins.  Without
    # this step valid empty Yahoo histories become hard failures forever and a
    # targeted repair cannot certify the fallback manifest.
    active_symbol_keys: set[str] = set()
    for record in live_records:
        active_symbol_keys.update(_candidate_symbol_keys("tw_stocks", record))
    delisted_symbol_keys: set[str] = set()
    for record in [
        *official_delisted_lifecycle_records,
        *discovered_delisted_records,
    ]:
        delisted_symbol_keys.update(_candidate_symbol_keys("tw_stocks", record))
    records = _apply_daily_listing_state(
        "tw_stocks",
        records,
        active_symbol_keys,
        delisted_symbol_keys,
    )
    return _filter_tw_records_for_supported_universe(
        records,
        excluded_records=excluded_records,
    )


def _discover_daily_stock_records(
    asset_class: str,
    args: argparse.Namespace,
    cached: list[SymbolRecord],
) -> list[SymbolRecord]:
    discovery_args = argparse.Namespace(**vars(args))
    discovery_args.mode = "download"
    discovery_args.limit = None
    discovery_args.symbols = None
    discovery_args.symbols_file = None

    if asset_class == "tw_stocks":
        return _resolve_tw_symbols(discovery_args, cached)
    if asset_class == "us_stocks":
        return _resolve_us_symbols(discovery_args, cached)
    return []


def _resolve_us_symbols(args: argparse.Namespace, cached: list[SymbolRecord]) -> list[SymbolRecord]:
    cached_incremental = _use_daily_update_cache_if_available("us_stocks", args, cached)
    if cached_incremental is not None:
        return cached_incremental

    repo_fallback_records = _load_repo_symbol_fallback("us_stocks")
    records = [] if _strict_no_fallback(args) else _records_from_defaults("us_stocks")
    try:
        print("[symbols] fetching us_stocks from Nasdaq (timeout=60s)…")
        fetched = _fetch_with_hard_timeout(_load_us_symbols_from_web, timeout=60)
        records.extend(fetched)
        print(f"[symbols] loaded {len(fetched)} us_stocks symbols from web")
    except Exception as exc:
        if _strict_no_fallback(args):
            raise RuntimeError(
                "Failed to load us_stocks symbols from Nasdaq; strict_no_fallback=true "
                "so static/repo/cached symbol fallback is disabled."
            ) from exc
        print(f"[symbols] fallback to static us_stocks list: {exc}")
        if repo_fallback_records:
            print(f"[symbols] using repo fallback manifest for us_stocks ({len(repo_fallback_records)} symbols)")
            records = repo_fallback_records
        elif cached:
            print(f"[symbols] using cached manifest as fallback ({len(cached)} symbols)")
            records = cached
    if _strict_no_fallback(args) and not records:
        raise RuntimeError(
            "Loaded zero us_stocks symbols from Nasdaq; strict_no_fallback=true "
            "so static/repo/cached symbol fallback is disabled."
        )

    if args.include_us_delisted:
        try:
            records.extend(
                _fetch_with_hard_timeout(
                    _load_us_delisted_from_alpha_vantage,
                    args.alpha_vantage_api_key,
                    timeout=60,
                )
            )
        except Exception as exc:
            print(f"[symbols] failed to load us delisted list: {exc}")
    if args.mode == "repair" and not _strict_no_fallback(args):
        # Current listings are not the historical repair universe. Preserve
        # durable identities and use reference descriptions only to fill names
        # lost by an older manifest rewrite; never change source provenance or
        # infer delisting from absence in today's listing response.
        tracked = _load_local_tracked_records(
            "us_stocks", _resolve_asset_output_dir(args, "us_stocks"), cached
        )
        records = _enrich_us_symbol_names(
            _dedupe_records_by_code([*cached, *tracked, *records]),
            [*records, *repo_fallback_records],
        )
    before_filter = len(records)
    records = _filter_us_records_for_broker_tradable_universe(records)
    if before_filter != len(records):
        print(
            f"[symbols] pruned {before_filter - len(records)} unsupported us_stocks records "
            "outside broker-tradable stock/ETF/ADR universe"
        )
    return records


def _resolve_crypto_symbols(args: argparse.Namespace, cached: list[SymbolRecord]) -> list[SymbolRecord]:
    cached_incremental = _use_daily_update_cache_if_available("crypto", args, cached)
    if cached_incremental is not None:
        return cached_incremental

    repo_fallback_records = _load_repo_symbol_fallback("crypto")
    records = [] if _strict_no_fallback(args) else _records_from_defaults("crypto")
    try:
        print("[symbols] fetching crypto list from CoinGecko (timeout=60s)…")
        fetched = _fetch_with_hard_timeout(_load_crypto_symbols_from_coingecko, timeout=60)
        records.extend(fetched)
        print(f"[symbols] loaded {len(fetched)} crypto symbols from CoinGecko")
    except Exception as exc:
        if _strict_no_fallback(args):
            raise RuntimeError(
                "Failed to load crypto symbols from CoinGecko; strict_no_fallback=true "
                "so static/repo/cached symbol fallback is disabled."
            ) from exc
        print(f"[symbols] fallback to static crypto list: {exc}")
        if repo_fallback_records:
            print(f"[symbols] using repo fallback manifest for crypto ({len(repo_fallback_records)} symbols)")
            records = repo_fallback_records
        elif cached:
            print(f"[symbols] using cached manifest as fallback ({len(cached)} symbols)")
            records = cached
    if _strict_no_fallback(args) and not records:
        raise RuntimeError(
            "Loaded zero crypto symbols from CoinGecko; strict_no_fallback=true "
            "so static/repo/cached symbol fallback is disabled."
        )
    return records


def _resolve_forex_symbols(args: argparse.Namespace, output_dir: Path, cached: list[SymbolRecord]) -> list[SymbolRecord]:
    cached_incremental = _use_daily_update_cache_if_available("forex", args, cached)
    if cached_incremental is not None:
        return cached_incremental

    repo_fallback_records = _load_repo_symbol_fallback("forex")
    records = [] if _strict_no_fallback(args) else _records_from_defaults("forex")
    if not _strict_no_fallback(args):
        records.extend(_load_cached_symbols_from_manifest(output_dir / "symbols.csv", "forex"))
        records.extend(_load_cached_symbols_from_whitelist(_whitelist_file_path(output_dir), "forex"))

    used_web_symbols = False
    try:
        print("[symbols] fetching forex symbols from Yahoo (timeout=60s)…")
        fetched = _fetch_with_hard_timeout(_load_forex_symbols_from_yahoo_page, timeout=60)
        records.extend(fetched)
        used_web_symbols = True
        print(f"[symbols] loaded {len(fetched)} forex symbols from Yahoo")
    except Exception as exc:
        if _strict_no_fallback(args):
            raise RuntimeError(
                "Failed to load forex symbols from Yahoo; strict_no_fallback=true "
                "so static/repo/cached symbol fallback is disabled."
            ) from exc
        print(f"[symbols] fallback to static forex list: {exc}")
    if not used_web_symbols:
        if repo_fallback_records:
            print(f"[symbols] using repo fallback manifest for forex ({len(repo_fallback_records)} symbols)")
            records.extend(repo_fallback_records)
        else:
            records.extend(_load_forex_expanded_fallback())
    if _strict_no_fallback(args) and not records:
        raise RuntimeError(
            "Loaded zero forex symbols from Yahoo; strict_no_fallback=true "
            "so static/repo/cached symbol fallback is disabled."
        )
    return records


def _dedupe_records_by_code(records: list[SymbolRecord]) -> list[SymbolRecord]:
    seen_codes: set[str] = set()
    deduped: list[SymbolRecord] = []
    for record in records:
        if record.code in seen_codes:
            continue
        seen_codes.add(record.code)
        deduped.append(record)
    return deduped


def _dedupe_excluded_records(
    records: list[ExcludedSymbolRecord],
) -> list[ExcludedSymbolRecord]:
    seen: set[tuple[str, str]] = set()
    deduped: list[ExcludedSymbolRecord] = []
    for record in records:
        key = (record.code, record.reason)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(record)
    return deduped


def _resolve_symbol_resolution(asset_class: str, args: argparse.Namespace) -> SymbolResolution:
    excluded_records: list[ExcludedSymbolRecord] = []
    if args.symbols_file:
        records = _load_symbols_from_file(asset_class, args.symbols_file)
        if asset_class == "tw_stocks":
            records = _filter_tw_records_for_supported_universe(
                records,
                excluded_records=excluded_records,
            )
        deduped = _dedupe_records_by_code(records)
        if args.limit is not None:
            deduped = deduped[: args.limit]
        manifest_records = list(deduped)
        output_dir = _resolve_asset_output_dir(args, asset_class)
        cached = _resolve_cached_manifest(output_dir, asset_class)
        known_records = list(cached)
        if _is_incremental_mode(args):
            known_records.extend(_load_repo_symbol_fallback(asset_class))
        known = {record.code: record for record in known_records}
        deduped = [known.get(record.code, record) for record in deduped]
        # A targeted run limits only the scheduled request set; it must not
        # replace the durable universe manifest with that subset.
        manifest_records = _dedupe_records_by_code([*cached, *manifest_records])
        return SymbolResolution(
            scheduled_records=deduped,
            manifest_records=manifest_records,
            new_codes=set(),
            excluded_records=_dedupe_excluded_records(excluded_records),
        )
    elif args.symbols:
        records = [_record_from_input(asset_class, symbol) for symbol in args.symbols]
        if asset_class == "tw_stocks":
            records = _filter_tw_records_for_supported_universe(
                records,
                excluded_records=excluded_records,
            )
        deduped = _dedupe_records_by_code(records)
        if args.limit is not None:
            deduped = deduped[: args.limit]
        manifest_records = list(deduped)
        output_dir = _resolve_asset_output_dir(args, asset_class)
        cached = _resolve_cached_manifest(output_dir, asset_class)
        known_records = list(cached)
        if _is_incremental_mode(args):
            known_records.extend(_load_repo_symbol_fallback(asset_class))
        known = {record.code: record for record in known_records}
        deduped = [known.get(record.code, record) for record in deduped]
        # Preserve the full cached manifest while scheduling only the
        # caller-requested symbols.
        manifest_records = _dedupe_records_by_code([*cached, *manifest_records])
        return SymbolResolution(
            scheduled_records=deduped,
            manifest_records=manifest_records,
            new_codes=set(),
            excluded_records=_dedupe_excluded_records(excluded_records),
        )
    else:
        output_dir = _resolve_asset_output_dir(args, asset_class)
        cached = _resolve_cached_manifest(output_dir, asset_class)
        blacklist_symbols = _load_blacklist(_blacklist_file_path(output_dir))
        is_incremental = _is_incremental_mode(args)
        mode_label = _mode_label(args)

        if is_incremental:
            active_records = _load_local_tracked_records(asset_class, output_dir, cached)
            if not _strict_no_fallback(args):
                active_records.extend(_records_from_defaults(asset_class))
            if not active_records and cached:
                # Manifest-only output dirs are partial bootstraps. Process them
                # once instead of leaving the asset permanently inert.
                active_records.extend(cached)
            if asset_class == "tw_stocks":
                active_before = len(active_records)
                active_records = _filter_tw_records_for_supported_universe(
                    active_records,
                    excluded_records=excluded_records,
                )
                if active_before != len(active_records):
                    print(
                        f"[symbols] {mode_label}: pruned {active_before - len(active_records)} "
                        "unsupported tw_stocks active records outside stock/ETF universe"
                    )
            elif asset_class == "us_stocks":
                active_before = len(active_records)
                active_records = _filter_us_records_for_broker_tradable_universe(active_records)
                if active_before != len(active_records):
                    print(
                        f"[symbols] {mode_label}: pruned {active_before - len(active_records)} "
                        "unsupported us_stocks active records outside broker-tradable universe"
                    )

            manifest_records = list(cached)
            manifest_records.extend(active_records)
            if asset_class == "tw_stocks":
                manifest_before = len(manifest_records)
                manifest_records = _filter_tw_records_for_supported_universe(
                    manifest_records,
                    excluded_records=excluded_records,
                )
                if manifest_before != len(manifest_records):
                    print(
                        f"[symbols] {mode_label}: pruned {manifest_before - len(manifest_records)} "
                        "unsupported tw_stocks manifest records outside stock/ETF universe"
                    )
            elif asset_class == "us_stocks":
                manifest_before = len(manifest_records)
                manifest_records = _filter_us_records_for_broker_tradable_universe(manifest_records)
                if manifest_before != len(manifest_records):
                    print(
                        f"[symbols] {mode_label}: pruned {manifest_before - len(manifest_records)} "
                        "unsupported us_stocks manifest records outside broker-tradable universe"
                    )
            known_before = {record.code for record in manifest_records}
            known_symbol_keys: set[str] = set()
            for record in manifest_records:
                known_symbol_keys.update(_candidate_symbol_keys(asset_class, record))
            new_codes: set[str] = set()
            active_discovery_symbols: set[str] = set()

            if getattr(args, "daily_retry_known_missing_symbols", False):
                active_codes = {record.code for record in active_records}
                known_missing = [record for record in cached if record.code not in active_codes]
                known_missing = (
                    _filter_tw_records_for_supported_universe(
                        known_missing,
                        excluded_records=excluded_records,
                    )
                    if asset_class == "tw_stocks"
                    else _filter_records_for_supported_universe(
                        asset_class,
                        known_missing,
                    )
                )
                if known_missing:
                    print(
                        f"[symbols] {mode_label}: retrying {len(known_missing)} known missing "
                        f"{asset_class} symbols from cached manifest"
                    )
                    active_records.extend(known_missing)

            if not _strict_no_fallback(args):
                repo_candidates = _load_repo_symbol_fallback(asset_class)
                repo_candidates = (
                    _filter_tw_records_for_supported_universe(
                        repo_candidates,
                        excluded_records=excluded_records,
                    )
                    if asset_class == "tw_stocks"
                    else _filter_records_for_supported_universe(
                        asset_class,
                        repo_candidates,
                    )
                )
                new_from_repo = [record for record in repo_candidates if record.code not in known_before]
                if new_from_repo:
                    print(
                        f"[symbols] {mode_label}: adding {len(new_from_repo)} new symbols "
                        f"from repo fallback manifest for {asset_class}"
                    )
                    active_records.extend(new_from_repo)
                    manifest_records.extend(new_from_repo)
                    new_codes.update(record.code for record in new_from_repo)
                    known_before.update(record.code for record in new_from_repo)

            if getattr(args, "daily_discover_symbols", True) and asset_class in {"tw_stocks", "us_stocks"}:
                try:
                    discovered = _discover_daily_stock_records(asset_class, args, cached)
                except Exception as exc:
                    if _strict_no_fallback(args):
                        raise RuntimeError(
                            f"Daily symbol discovery failed for {asset_class}; strict_no_fallback=true "
                            "so cached/repo discovery fallback is disabled."
                        ) from exc
                    print(f"[symbols] {mode_label}: discovery failed for {asset_class}: {exc}")
                else:
                    discovered = (
                        _filter_tw_records_for_supported_universe(
                            discovered,
                            excluded_records=excluded_records,
                        )
                        if asset_class == "tw_stocks"
                        else _filter_records_for_supported_universe(
                            asset_class,
                            discovered,
                        )
                    )
                    discovered_active_symbols: set[str] = set()
                    discovered_delisted_symbols: set[str] = set()
                    for record in discovered:
                        target = discovered_delisted_symbols if _is_delisted_record(record) else discovered_active_symbols
                        target.update(_candidate_symbol_keys(asset_class, record))
                    for record in [*active_records, *manifest_records]:
                        if (
                            _is_delisted_record(record)
                            and not _is_delisted_archive_record(record)
                            and _record_overlaps_symbols(asset_class, record, discovered_active_symbols)
                        ):
                            active_discovery_symbols.update(_candidate_symbol_keys(asset_class, record) & discovered_active_symbols)
                    active_records = _apply_daily_listing_state(
                        asset_class,
                        active_records,
                        discovered_active_symbols,
                        discovered_delisted_symbols,
                    )
                    manifest_records = _apply_daily_listing_state(
                        asset_class,
                        manifest_records,
                        discovered_active_symbols,
                        discovered_delisted_symbols,
                    )
                    known_symbol_keys = set()
                    for record in manifest_records:
                        known_symbol_keys.update(_candidate_symbol_keys(asset_class, record))

                    new_from_discovery = [
                        record
                        for record in discovered
                        if record.code not in known_before
                        and not (
                            _is_delisted_record(record)
                            and (
                                _candidate_symbol_keys(asset_class, record) & known_symbol_keys
                                or _all_candidate_symbols_blacklisted(asset_class, record, blacklist_symbols)
                            )
                        )
                    ]
                    if new_from_discovery:
                        print(
                            f"[symbols] {mode_label}: adding {len(new_from_discovery)} new symbols "
                            f"from upstream discovery for {asset_class}"
                        )
                        active_records.extend(new_from_discovery)
                        manifest_records.extend(new_from_discovery)
                        new_codes.update(record.code for record in new_from_discovery)
                        for record in new_from_discovery:
                            known_symbol_keys.update(_candidate_symbol_keys(asset_class, record))
                            if not _is_delisted_record(record):
                                active_discovery_symbols.update(_candidate_symbol_keys(asset_class, record) & discovered_active_symbols)

            if asset_class == "tw_stocks":
                active_records = _filter_tw_records_for_supported_universe(
                    active_records,
                    excluded_records=excluded_records,
                )
                manifest_records = _filter_tw_records_for_supported_universe(
                    manifest_records,
                    excluded_records=excluded_records,
                )
            elif asset_class == "us_stocks":
                active_records = _filter_us_records_for_broker_tradable_universe(active_records)
                manifest_records = _filter_us_records_for_broker_tradable_universe(manifest_records)

            active_deduped = _dedupe_records_by_code(active_records)
            manifest_deduped = _dedupe_records_by_code(manifest_records)
            if args.limit is not None:
                active_deduped = active_deduped[: args.limit]
                manifest_deduped = manifest_deduped[: args.limit]
            print(
                f"[symbols] {mode_label}: scheduled {asset_class} "
                f"({len(active_deduped)} scheduled, {len(manifest_deduped)} known; "
                "parquet+whitelist+defaults+new_discovery)"
            )
            return SymbolResolution(
                scheduled_records=active_deduped,
                manifest_records=manifest_deduped,
                new_codes=new_codes,
                active_discovery_symbols=active_discovery_symbols,
                excluded_records=_dedupe_excluded_records(excluded_records),
            )

        if asset_class == "tw_stocks":
            records = _resolve_tw_symbols(
                args,
                cached,
                excluded_records=excluded_records,
            )
        elif asset_class == "us_stocks":
            records = _resolve_us_symbols(args, cached)
        elif asset_class == "crypto":
            records = _resolve_crypto_symbols(args, cached)
        elif asset_class == "forex":
            records = _resolve_forex_symbols(args, output_dir, cached)
        else:
            records = _records_from_defaults(asset_class)

    if asset_class == "tw_stocks":
        records = _filter_tw_records_for_supported_universe(
            records,
            excluded_records=excluded_records,
        )
    deduped = _dedupe_records_by_code(records)

    manifest_records = list(deduped)
    if args.limit is not None:
        deduped = deduped[: args.limit]
    return SymbolResolution(
        scheduled_records=deduped,
        manifest_records=(
            manifest_records
            if asset_class == "us_stocks" and args.mode == "repair"
            else deduped
        ),
        new_codes=set(),
        excluded_records=_dedupe_excluded_records(excluded_records),
    )


def _resolve_symbols(asset_class: str, args: argparse.Namespace) -> list[SymbolRecord]:
    return _resolve_symbol_resolution(asset_class, args).scheduled_records


def _download_symbol(
    asset_class: str,
    record: SymbolRecord,
    output_dir: Path,
    start_date: str,
    end_date: str,
    retries: int,
    refresh: bool,
    merge_existing: bool = False,
    blacklist_symbols: set[str] | None = None,
    blacklist_path: Path | None = None,
    blacklist_lock: threading.Lock | None = None,
    whitelist_symbols: set[str] | None = None,
    whitelist_path: Path | None = None,
    whitelist_lock: threading.Lock | None = None,
    request_rate_limiter: RequestRateLimiter | None = None,
    yfinance_session: object | None = None,
    symbol_timeout_seconds: float | None = None,
    source_page_observer: Callable[[], None] | None = None,
) -> DownloadResult:
    output_path = output_dir / f"{record.code}_features.parquet"
    deadline = (
        time.monotonic() + float(symbol_timeout_seconds)
        if symbol_timeout_seconds is not None and symbol_timeout_seconds > 0
        else None
    )

    def remaining_budget() -> float:
        if deadline is None:
            return float("inf")
        return max(0.0, deadline - time.monotonic())

    def require_budget() -> None:
        if remaining_budget() <= 0:
            raise TimeoutError("Yahoo symbol repair time budget exhausted")

    def timed_out_result() -> DownloadResult:
        return DownloadResult(
            asset_class=asset_class,
            code=record.code,
            yahoo_symbol=record.yahoo_symbol,
            market=record.market,
            status="failed",
            rows=0,
            output_path=None,
            message=f"repair timed out after {symbol_timeout_seconds}s",
        )

    candidates_to_try = _available_candidate_symbols(asset_class, record, blacklist_symbols)
    if not candidates_to_try:
        return DownloadResult(
            asset_class=asset_class,
            code=record.code,
            yahoo_symbol=record.yahoo_symbol,
            market=record.market,
            status=_skip_status_for_unavailable_record(record),
            rows=0,
            output_path=str(output_path) if path_exists(output_path) else None,
            message="All candidate Yahoo symbols are in blacklist.",
        )
    if path_exists(output_path) and not refresh:
        if merge_existing:
            pass
        else:
            try:
                existing_rows = _read_parquet_row_count(output_path)
                existing_info = _load_existing_file_info(output_path)
                if existing_info.error is not None:
                    raise RuntimeError(existing_info.error)
                if asset_class == "crypto" and not _frame_matches_expected_interval(
                    _read_parquet_frame(output_path),
                    YF_CRYPTO_INTRADAY_SECONDS,
                ):
                    print(
                        f"[download] {record.code}: existing parquet does not look like "
                        f"{YF_CRYPTO_INTRADAY_INTERVAL}; rebuilding from crypto intraday source"
                    )
                else:
                    return DownloadResult(
                        asset_class=asset_class,
                        code=record.code,
                        yahoo_symbol=record.yahoo_symbol,
                        market=record.market,
                        status="skipped_existing",
                        rows=existing_rows,
                        output_path=str(output_path),
                        first_date=existing_info.first_date,
                        last_date=existing_info.last_date,
                        checked_through_date=existing_info.checked_through_date,
                    )
            except Exception as exc:
                return DownloadResult(
                    asset_class=asset_class,
                    code=record.code,
                    yahoo_symbol=record.yahoo_symbol,
                    market=record.market,
                    status="failed_existing_read",
                    rows=0,
                    output_path=str(output_path),
                    message=str(exc),
                )

    existing_frame: object | None = None
    existing_requested_start_date: str | None = None
    if path_exists(output_path) and merge_existing:
        try:
            existing_requested_start_date = _load_existing_file_info(
                output_path
            ).requested_start_date
            existing_frame = _read_parquet_frame(output_path)
            if asset_class == "crypto" and not _frame_matches_expected_interval(
                existing_frame,
                YF_CRYPTO_INTRADAY_SECONDS,
            ):
                print(
                    f"[download] {record.code}: existing parquet does not look like "
                    f"{YF_CRYPTO_INTRADAY_INTERVAL}; rebuilding from crypto intraday source"
                )
                existing_frame = None
            elif "date" in existing_frame.columns:
                existing_frame = _canonicalize_feature_frame(
                    existing_frame,
                    keep_zero_volume=asset_class != "forex",
                    daily=asset_class != "crypto",
                )
        except Exception as exc:
            existing_frame = None
            print(f"[download] merge-existing read failed for {source_name(output_path)}: {exc}")

    yf_interval = YF_CRYPTO_INTRADAY_INTERVAL if asset_class == "crypto" else "1d"
    effective_start_date = start_date
    if asset_class == "crypto":
        max_lookback_start = (_parse_date(end_date) - timedelta(days=YF_CRYPTO_MAX_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
        if _parse_date(start_date) < _parse_date(max_lookback_start):
            effective_start_date = max_lookback_start
            print(
                f"[download] {record.code}: clamp start_date to {effective_start_date} "
                f"for Yahoo intraday {yf_interval} limit"
            )

    period_end_exclusive = (_parse_date(end_date) + timedelta(days=1)).strftime("%Y-%m-%d")
    last_error: str | None = None
    for candidate_symbol in candidates_to_try:
        successful_windows = {}
        for attempt in range(retries + 1):
            if remaining_budget() <= 0:
                return timed_out_result()
            try:
                bare_chart_rate_limit_error: BaseException | None = None

                def _download_frame(window_start: str, window_end: str, symbol: str = candidate_symbol) -> object:
                    nonlocal bare_chart_rate_limit_error
                    def session_chart() -> object:
                        require_budget()
                        if yfinance_session is not None:
                            return _download_yahoo_chart_frame(
                                symbol=symbol,
                                start_date=window_start,
                                end_date_exclusive=window_end,
                                interval=yf_interval,
                                timeout=20,
                                session=yfinance_session,
                            )
                        if request_rate_limiter is not None:
                            request_rate_limiter.wait()
                        require_budget()
                        return _download_yfinance_frame(
                            symbol=symbol,
                            start_date=window_start,
                            end_date_exclusive=window_end,
                            interval=yf_interval,
                            timeout=20,
                            session=yfinance_session,
                        )

                    if not _yahoo_chart_route_available():
                        return session_chart()
                    if request_rate_limiter is not None:
                        request_rate_limiter.wait()
                    require_budget()
                    # Check the circuit only after claiming the bare-route
                    # slot. Another worker may have observed a 429 while this
                    # worker was waiting; checking earlier would let a whole
                    # batch hit the blocked route and extend cooldown N times.
                    if not _yahoo_chart_route_available():
                        return session_chart()
                    try:
                        return _download_yahoo_chart_frame(
                            symbol=symbol,
                            start_date=window_start,
                            end_date_exclusive=window_end,
                            interval=yf_interval,
                            timeout=20,
                        )
                    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
                        # yfinance is a second HTTP route to the same upstream,
                        # not a free retry outside the provider budget. After a
                        # 429, defer the whole provider and claim a new slot for
                        # the cookie/session-backed chart request. Every request
                        # made by that session is independently metered.
                        is_rate_limited = (
                            isinstance(exc, HTTPError) and exc.code == 429
                        ) or "too many requests" in str(exc).lower()
                        if is_rate_limited:
                            bare_chart_rate_limit_error = exc
                            _defer_yahoo_chart_route(
                                YAHOO_CHART_429_COOLDOWN_SECONDS
                            )
                            if request_rate_limiter is not None:
                                request_rate_limiter.defer(5.0)
                        return session_chart()

                # Guard Yahoo chart API calls against indefinite socket/DNS
                # stalls. Do not use redirect_stdout/redirect_stderr here:
                # those mutate process-global streams and are unsafe across
                # concurrent symbol threads.
                frames = []
                for window_start, window_end in _history_request_windows(
                    effective_start_date, period_end_exclusive, yf_interval,
                ):
                    window = window_start, window_end
                    if window in successful_windows:
                        frames.append(successful_windows[window])
                        continue
                    try:
                        frame = _fetch_with_hard_timeout(
                            lambda left=window_start, right=window_end: _download_frame(left, right),
                            timeout=min(YF_DOWNLOAD_HARD_TIMEOUT_SECONDS, remaining_budget()),
                        )
                    except Exception as exc:
                        if frames and _captured_indicates_unavailable(str(exc).lower()):
                            # One range proved the symbol exists. An ambiguous
                            # absence in another cannot blacklist it or validate
                            # the requested historical range.
                            raise RuntimeError(f"Yahoo history window {window_start}..{window_end} unverified") from exc
                        raise
                    if source_page_observer is not None:
                        source_page_observer()
                    require_budget()
                    if frame is not None and not frame.is_empty():
                        successful_windows[window] = frame
                        frames.append(frame)
                frame = (
                    pl.concat(frames, how="diagonal_relaxed") if len(frames) > 1
                    else frames[0] if frames else _empty_feature_frame()
                )
                normalized = _normalize_download_frame(
                    frame,
                    keep_zero_volume=asset_class != "forex",
                    daily=asset_class != "crypto",
                )
                if (
                    yfinance_session is None
                    and bare_chart_rate_limit_error is not None
                    and normalized.is_empty()
                ):
                    raise bare_chart_rate_limit_error
                if normalized.is_empty():
                    if asset_class == "tw_stocks" and record.market == "tw_delisted":
                        _blacklist_symbol(
                            candidate_symbol,
                            blacklist_symbols,
                            blacklist_path,
                            blacklist_lock,
                        )
                        return DownloadResult(
                            asset_class=asset_class,
                            code=record.code,
                            yahoo_symbol=candidate_symbol,
                            market=record.market,
                            status="failed",
                            rows=0,
                            output_path=None,
                            message=(
                                f"{candidate_symbol}: unavailable or delisted; "
                                "Yahoo returned a valid empty history."
                            ),
                        )
                    last_error = f"{candidate_symbol}: Yahoo returned no rows."
                    if attempt < retries:
                        time.sleep(min(0.8 * (attempt + 1), remaining_budget()))
                        continue
                    break

                if existing_frame is not None and not existing_frame.is_empty():
                    normalized = _merge_feature_frames(
                        existing_frame,
                        normalized,
                        keep_zero_volume=asset_class != "forex",
                        daily=asset_class != "crypto",
                    )

                # Once the cooperative deadline expires, an old worker must
                # not publish a repair after its caller has declared timeout.
                require_budget()
                first_date, last_date = _write_feature_parquet_atomic(
                    normalized,
                    output_path,
                    asset_class=asset_class,
                    requested_end_date=end_date,
                    requested_start_date=(
                        min(existing_requested_start_date, effective_start_date)
                        if existing_requested_start_date is not None
                        else effective_start_date
                    ),
                )
                _whitelist_symbol(candidate_symbol, whitelist_symbols, whitelist_path, whitelist_lock)
                return DownloadResult(
                    asset_class=asset_class,
                    code=record.code,
                    yahoo_symbol=candidate_symbol,
                    market=record.market,
                    status="updated",
                    rows=int(normalized.height),
                    output_path=str(output_path),
                    first_date=first_date,
                    last_date=last_date,
                    checked_through_date=end_date,
                )
            except Exception as exc:
                if remaining_budget() <= 0:
                    return timed_out_result()
                last_error = f"{candidate_symbol}: {exc}"
                if _captured_indicates_unavailable(str(exc).lower()):
                    _blacklist_symbol(candidate_symbol, blacklist_symbols, blacklist_path, blacklist_lock)
                    break
                if attempt < retries:
                    is_rate_limited = isinstance(exc, HTTPError) and exc.code == 429
                    if is_rate_limited or "too many requests" in str(exc).lower():
                        delay = 5.0 * (2**attempt)
                        if request_rate_limiter is not None:
                            request_rate_limiter.defer(delay)
                        else:
                            time.sleep(min(delay, remaining_budget()))
                    else:
                        time.sleep(min(0.8 * (attempt + 1), remaining_budget()))

    return DownloadResult(
        asset_class=asset_class,
        code=record.code,
        yahoo_symbol=record.yahoo_symbol,
        market=record.market,
        status="failed",
        rows=0,
        output_path=None,
        message=last_error,
    )


def _write_symbol_manifest(
    output_dir: Path,
    records: list[SymbolRecord],
    *,
    asset_class: str,
    excluded_records: list[ExcludedSymbolRecord] | None = None,
) -> None:
    manifest_path = output_dir / "symbols.csv"
    _require_polars()
    exclusions = list(excluded_records or [])
    included = list(records)
    if asset_class == "tw_stocks":
        included = _filter_tw_records_for_supported_universe(
            included,
            excluded_records=exclusions,
        )
    included = _dedupe_records_by_code(included)
    exclusions = _dedupe_excluded_records(exclusions)
    atomic_write_text(
        manifest_path, pl.DataFrame([asdict(record) for record in included]).write_csv(),
    )

    reason_counts: dict[str, int] = {}
    for record in exclusions:
        reason_counts[record.reason] = reason_counts.get(record.reason, 0) + 1
    atomic_write_json(
        output_dir / "symbols_manifest_summary.json",
        {
            "schema_version": 1,
            "generated_at_utc": datetime.now(timezone.utc)
            .replace(microsecond=0)
            .isoformat(),
            "asset_class": asset_class,
            "included_record_count": len(included),
            "excluded_record_count": len(exclusions),
            "excluded_reason_counts": reason_counts,
            "excluded_records": [asdict(record) for record in exclusions],
        },
        sort_keys=True,
    )


def _load_symbols_from_manifest_csv(manifest_path: Path, asset_class: str) -> list[SymbolRecord]:
    """Read a symbols.csv written by _write_symbol_manifest(). No pattern filter; works for all asset classes."""
    if not path_exists(manifest_path):
        return []
    try:
        frame = _read_csv_frame(manifest_path)
    except Exception:
        return []
    required = {"code", "name", "market", "yahoo_symbol"}
    if not required.issubset(frame.columns):
        return []
    records: list[SymbolRecord] = []
    for row in frame.iter_rows(named=True):
        code = str(row.get("code", "")).strip().upper()
        yahoo_symbol = str(row.get("yahoo_symbol", "")).strip().upper()
        if not code or not yahoo_symbol:
            continue
        name = str(row.get("name", code)).strip() or code
        market = str(row.get("market", asset_class)).strip() or asset_class
        records.append(
            _normalize_manifest_record(
                asset_class,
                code=code,
                name=name,
                market=market,
                yahoo_symbol=yahoo_symbol,
            )
        )
    return records


def _report_frame_from_rows(rows: list[dict[str, object]], columns: list[str]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame({column: [] for column in columns})
    return pl.DataFrame(rows, infer_schema_length=None).select(columns)


def _write_download_artifacts(
    output_dir: Path,
    asset_class: str,
    results: list[DownloadResult],
    *,
    manifest_codes: set[str] | None = None,
) -> None:
    report_path = output_dir / "download_report.csv"
    _require_polars()
    report_columns = [
        "asset_class",
        "code",
        "yahoo_symbol",
        "market",
        "status",
        "rows",
        "output_path",
        "message",
        "first_date",
        "last_date",
        "checked_through_date",
    ]
    report_rows = [asdict(result) for result in results]
    report_frame = _report_frame_from_rows(report_rows, report_columns)
    if manifest_codes is not None and source_is_file(report_path):
        try:
            # Security identifiers are strings: inferring 0050 as integer 50
            # silently drops a valid ETF when filtering the preserved rows.
            previous = pl.read_csv(
                report_path, infer_schema_length=10000,
                schema_overrides={"code": pl.String},
            )
            if not set(report_columns) <= set(previous.columns):
                raise ValueError("missing report columns")
            previous = previous.select(report_columns).filter(
                pl.col("code").is_in(sorted(manifest_codes))
            )
            report_frame = (
                pl.concat([previous, report_frame], how="diagonal_relaxed")
                .unique(subset=["code"], keep="last", maintain_order=True)
            )
        except Exception as exc:
            # Only a complete replacement may discard an unreadable report.
            # A targeted repair has no evidence for the untouched symbols.
            if not manifest_codes <= {result.code for result in results}:
                raise ValueError(
                    f"Cannot preserve previous download report during partial update: {report_path}"
                ) from exc

    counts: dict[str, int] = {}
    total_rows = 0
    for row in report_frame.iter_rows(named=True):
        status = str(row.get("status") or "")
        counts[status] = counts.get(status, 0) + 1
        total_rows += int(row.get("rows") or 0)

    summary = {
        "asset_class": asset_class,
        "symbol_count": report_frame.height,
        "run_symbol_count": len(results),
        "row_count": total_rows,
        "status_counts": counts,
    }
    if manifest_codes is not None:
        summary["manifest_symbol_count"] = len(manifest_codes)
    if asset_class == "crypto":
        summary["interval"] = YF_CRYPTO_INTRADAY_INTERVAL
        summary["max_lookback_days"] = YF_CRYPTO_MAX_LOOKBACK_DAYS
    # Publish each file atomically after both payloads validate. These are
    # separate files, not a claim of a multi-file transaction or source freshness.
    atomic_write_text(report_path, report_frame.write_csv())
    atomic_write_json(output_dir / "download_summary.json", summary)


def _resolve_asset_output_dir(args: argparse.Namespace, asset_class: str) -> Path:
    explicit_output = getattr(args, "output_dir", None)
    if explicit_output:
        if args.asset == "all":
            raise ValueError("--output-dir cannot be combined with --asset all. Use --output-root instead.")
        return Path(explicit_output)
    output = Path(args.output_root) / asset_class
    return output / "1m" if asset_class == "crypto" else output


def _load_existing_file_info(output_path: Path) -> ExistingFileInfo:
    if not path_exists(output_path):
        return ExistingFileInfo(None, None, "missing", set())

    pyarrow_info = _load_existing_file_info_pyarrow(output_path)
    if pyarrow_info is not None:
        return pyarrow_info

    return ExistingFileInfo(None, None, "read_error: pyarrow not available", set())


def _summarize_repair_coverage(checks: list[RepairCheck], target_end: str) -> tuple[str | None, str | None, int | None, int]:
    first_dates = [_parse_date(check.first_date).date() for check in checks if check.first_date]
    last_dates = [_parse_date(check.last_date).date() for check in checks if check.last_date]
    if not first_dates or not last_dates:
        return None, None, None, 0

    oldest = min(first_dates)
    newest = max(last_dates)
    lag_days = (_parse_date(target_end).date() - newest).days
    return oldest.isoformat(), newest.isoformat(), lag_days, len(last_dates)


def _summarize_post_repair_coverage(
    checks: list[RepairCheck],
    results: list[DownloadResult],
    target_end: str,
) -> tuple[str | None, str | None, int | None, int]:
    """Compute post-repair coverage from in-memory data without re-reading disk."""
    repaired_last_dates = {
        r.code: r.last_date
        for r in results
        if r.status in {"repaired", "schema_repaired", "new_symbol_repaired"} and r.last_date
    }
    terminal_results = {
        result.code: result
        for result in results
        if result.status in {"not_found", "delisted_no_history", "delisted_removed"}
    }

    first_dates: list[date] = []
    last_dates: list[date] = []
    for check in checks:
        if check.status == "broken" or check.first_date is None:
            continue
        terminal_result = terminal_results.get(check.record.code)
        if terminal_result is not None and not source_is_file(check.output_path):
            # A terminal refresh may quarantine an unverified legacy parquet.
            # Do not keep reporting its precheck dates after it left the active
            # input root. A valid existing history that remains active still
            # counts even when the upstream is currently unavailable.
            continue
        first_dates.append(_parse_date(check.first_date).date())
        repaired_last_date = repaired_last_dates.get(check.record.code)
        if repaired_last_date:
            last_dates.append(_parse_date(repaired_last_date).date())
        elif check.last_date:
            last_dates.append(_parse_date(check.last_date).date())

    if not first_dates or not last_dates:
        return None, None, None, 0

    oldest = min(first_dates)
    newest = max(last_dates)
    lag_days = (_parse_date(target_end).date() - newest).days
    return oldest.isoformat(), newest.isoformat(), lag_days, len(last_dates)


def _resolve_repair_plan(
    asset_class: str,
    args: argparse.Namespace,
    records: list[SymbolRecord],
    output_dir: Path,
    new_codes: set[str] | None = None,
) -> list[RepairCheck]:
    checks: list[RepairCheck] = []
    required_columns = _repair_required_columns(asset_class)
    new_codes = new_codes or set()
    target_end = args.end_date or _today_str()
    requested_target_end_dt = _parse_date(target_end).date()
    target_end_dt = _effective_repair_target_end_date(asset_class, args)
    overlap = max(1, args.repair_overlap_days)
    precheck_loader = PrecheckLoader() if args.precheck_file_timeout_seconds > 0 else None
    blacklist_path = _blacklist_file_path(output_dir)
    blacklist_symbols = _load_blacklist(blacklist_path)
    blacklist_lock = threading.Lock()
    retry_blacklisted = bool(getattr(args, "retry_blacklisted_repair_symbols", False))
    quality_by_code = {row['code']: row for row in pending_requests(output_dir)}

    def _unavailable_skip(
        record: SymbolRecord,
        output_path: Path,
        first_date: str | None,
        last_date: str | None,
    ) -> RepairCheck:
        return RepairCheck(
            record=record,
            status=_skip_status_for_unavailable_record(record),
            output_path=output_path,
            first_date=first_date,
            last_date=last_date,
            repair_start_date=None,
            merge_existing=False,
            message="All candidate Yahoo symbols are in blacklist.",
        )

    def _delisted_no_history(
        record: SymbolRecord,
        output_path: Path,
        reason: str,
    ) -> RepairCheck:
        quarantined: Path | None = None
        if path_exists(output_path):
            try:
                quarantined = _quarantine_unverified_yahoo_file(
                    output_dir=output_dir,
                    record=record,
                    original_path=output_path,
                    precheck_status="delisted_no_history",
                    reason=reason,
                )
            except Exception as exc:
                return RepairCheck(
                    record=record,
                    status="broken",
                    output_path=output_path,
                    first_date=None,
                    last_date=None,
                    repair_start_date=None,
                    merge_existing=False,
                    message=f"failed to quarantine delisted no-history file: {exc}",
                )
        _blacklist_record_symbols(record.yahoo_symbol, blacklist_symbols, blacklist_path, blacklist_lock)
        return RepairCheck(
            record=record,
            status="delisted_removed" if quarantined is not None else "delisted_no_history",
            output_path=output_path,
            first_date=None,
            last_date=None,
            repair_start_date=None,
            merge_existing=False,
            message=(
                f"{reason}; quarantined_unverified_yahoo={quarantined}"
                if quarantined is not None
                else reason
            ),
        )

    progress = tqdm(records, desc=f"precheck:{asset_class}", unit="symbol")
    try:
        for record in progress:
            progress.set_postfix_str(record.code, refresh=False)
            output_path = output_dir / f"{record.code}_features.parquet"
            verify_tw_delisted = (
                asset_class == "tw_stocks"
                and _is_delisted_record(record)
                and bool(getattr(args, "verify_tw_delisted_history", False))
            )
            try:
                if precheck_loader is not None:
                    info = precheck_loader.load_with_timeout(output_path, args.precheck_file_timeout_seconds)
                else:
                    info = _load_existing_file_info(output_path)
            except PrecheckTimeoutError as exc:
                _blacklist_record_symbols(record.yahoo_symbol, blacklist_symbols, blacklist_path, blacklist_lock)
                checks.append(
                    RepairCheck(
                        record=record,
                        status="broken",
                        output_path=output_path,
                        first_date=None,
                        last_date=None,
                        repair_start_date=args.start_date,
                        merge_existing=False,
                        message=str(exc),
                    )
                )
                continue
            except Exception as exc:
                checks.append(
                    RepairCheck(
                        record=record,
                        status="broken",
                        output_path=output_path,
                        first_date=None,
                        last_date=None,
                        repair_start_date=args.start_date,
                        merge_existing=False,
                        message=str(exc),
                    )
                )
                continue
            first_date = info.first_date
            last_date = info.last_date
            error = info.error
            columns = info.columns
            checked_through_date = info.checked_through_date
            if record.code in quality_by_code:
                intent = quality_by_code[record.code]
                repair_start = intent.get('repair_start_date') or first_date or args.start_date
                try:
                    repair_start = date.fromisoformat(repair_start[:10]).isoformat()
                except (ValueError, TypeError):
                    repair_start = args.start_date
                checks.append(RepairCheck(record=record,
                    status='broken' if error not in {None, 'missing'} else 'quality_recheck',
                    output_path=output_path, first_date=first_date, last_date=last_date,
                    repair_start_date=repair_start, merge_existing=error is None,
                    message='Stable audited anomaly; finite original-source recheck, not a claimed gap fill'))
                continue
            if error == "missing":
                if _is_delisted_record(record) and not verify_tw_delisted:
                    checks.append(_delisted_no_history(record, output_path, "confirmed delisted with no local history"))
                    continue
                if not retry_blacklisted and _all_candidate_symbols_blacklisted(asset_class, record, blacklist_symbols):
                    checks.append(_unavailable_skip(record, output_path, None, None))
                    continue
                checks.append(
                    RepairCheck(
                        record=record,
                        status="new_symbol" if record.code in new_codes else "missing",
                        output_path=output_path,
                        first_date=None,
                        last_date=None,
                        repair_start_date=args.start_date,
                        merge_existing=False,
                    )
                )
                continue
            if error is not None:
                if _is_delisted_record(record) and not verify_tw_delisted:
                    if error in {"empty", "no_valid_date"}:
                        checks.append(_delisted_no_history(record, output_path, f"confirmed delisted with no usable history: {error}"))
                    else:
                        checks.append(_unavailable_skip(record, output_path, None, None))
                    continue
                checks.append(
                    RepairCheck(
                        record=record,
                        status="broken",
                        output_path=output_path,
                        first_date=None,
                        last_date=None,
                        repair_start_date=args.start_date,
                        merge_existing=False,
                        message=error,
                    )
                )
                continue
            if last_date is None:
                if _is_delisted_record(record) and not verify_tw_delisted:
                    checks.append(_delisted_no_history(record, output_path, "confirmed delisted with no valid dates"))
                    continue
                checks.append(
                    RepairCheck(
                        record=record,
                        status="empty",
                        output_path=output_path,
                        first_date=None,
                        last_date=None,
                        repair_start_date=args.start_date,
                        merge_existing=False,
                    )
                )
                continue

            missing_required = sorted(required_columns - columns)
            if missing_required:
                if _is_delisted_record(record) and not verify_tw_delisted:
                    checks.append(
                        _delisted_no_history(
                            record,
                            output_path,
                            f"confirmed delisted with schema mismatch: "
                            f"missing_required_columns={','.join(missing_required)}",
                        )
                    )
                    continue
                if not retry_blacklisted and _all_candidate_symbols_blacklisted(asset_class, record, blacklist_symbols):
                    checks.append(_unavailable_skip(record, output_path, first_date, last_date))
                    continue
                checks.append(
                    RepairCheck(
                        record=record,
                        status="schema_mismatch",
                        output_path=output_path,
                        first_date=first_date,
                        last_date=last_date,
                        repair_start_date=args.start_date,
                        merge_existing=False,
                        message=f"missing_required_columns={','.join(missing_required)}",
                    )
                )
                continue

            local_last_dt = _parse_date(last_date).date()
            if _is_delisted_record(record) and not verify_tw_delisted:
                checks.append(_unavailable_skip(record, output_path, first_date, last_date))
                continue

            if not retry_blacklisted and _all_candidate_symbols_blacklisted(asset_class, record, blacklist_symbols):
                checks.append(_unavailable_skip(record, output_path, first_date, last_date))
                continue

            requested_start_dt = _parse_date(args.start_date).date()
            checked_start_dt = (
                _parse_date(info.requested_start_date).date()
                if info.requested_start_date
                else None
            )
            if asset_class == "tw_stocks" and (
                checked_start_dt is None or checked_start_dt > requested_start_dt
            ):
                metadata_detail = (
                    f", metadata_error={info.metadata_error}"
                    if info.metadata_error
                    else ""
                )
                checks.append(
                    RepairCheck(
                        record=record,
                        status="historical_start_unverified",
                        output_path=output_path,
                        first_date=first_date,
                        last_date=last_date,
                        repair_start_date=args.start_date,
                        checked_through_date=checked_through_date,
                        merge_existing=True,
                        message=(
                            f"requested_start={args.start_date}, "
                            f"checked_start={info.requested_start_date}"
                            f"{metadata_detail}"
                        ),
                    )
                )
                continue

            if (
                asset_class == "us_stocks"
                and bool(getattr(args, "verify_us_history_head", False))
                and not info.metadata_error
                and info.asset_class == asset_class
                and (checked_start_dt is None or checked_start_dt > requested_start_dt)
            ):
                checks.append(
                    RepairCheck(
                        record=record,
                        status="historical_head_extension",
                        output_path=output_path,
                        first_date=first_date,
                        last_date=last_date,
                        repair_start_date=args.start_date,
                        checked_through_date=checked_through_date,
                        merge_existing=True,
                        message=(
                            f"requested_start={args.start_date}, "
                            f"checked_start={info.requested_start_date}; "
                            "retain local rows if upstream history is unavailable"
                        ),
                    )
                )
                continue

            metadata_problems: list[str] = []
            if info.metadata_error:
                metadata_problems.append(info.metadata_error)
            if info.asset_class is not None and info.asset_class != asset_class:
                metadata_problems.append(
                    f"asset_class={info.asset_class!r}, expected={asset_class!r}"
                )
            if metadata_problems:
                checks.append(
                    RepairCheck(
                        record=record,
                        status="metadata_invalid",
                        output_path=output_path,
                        first_date=first_date,
                        last_date=last_date,
                        repair_start_date=args.start_date,
                        checked_through_date=checked_through_date,
                        merge_existing=False,
                        message="; ".join(metadata_problems),
                    )
                )
                continue

            if _is_incremental_mode(args) and args.daily_stale_max_lag_days > 0:
                lag_days = (target_end_dt - local_last_dt).days
                if lag_days > args.daily_stale_max_lag_days:
                    checks.append(
                        RepairCheck(
                            record=record,
                            status="lagging_skip",
                            output_path=output_path,
                            first_date=first_date,
                            last_date=last_date,
                            repair_start_date=None,
                            checked_through_date=checked_through_date,
                            merge_existing=False,
                            message=(
                                f"lag_days={lag_days} exceeds daily_stale_max_lag_days="
                                f"{args.daily_stale_max_lag_days}"
                            ),
                        )
                    )
                    continue

            checked_through_dt = _parse_date(checked_through_date).date() if checked_through_date else None
            if local_last_dt >= target_end_dt:
                checks.append(
                    RepairCheck(
                        record=record,
                        status="current",
                        output_path=output_path,
                        first_date=first_date,
                        last_date=last_date,
                        repair_start_date=None,
                        checked_through_date=checked_through_date,
                    )
                )
                continue
            if (
                checked_through_dt is not None
                and checked_through_dt >= requested_target_end_dt
            ):
                checks.append(
                    RepairCheck(
                        record=record,
                        status="current",
                        output_path=output_path,
                        first_date=first_date,
                        last_date=last_date,
                        repair_start_date=None,
                        checked_through_date=checked_through_date,
                        message=f"checked_through={checked_through_date}",
                    )
                )
                continue

            repair_start_dt = max(_parse_date(args.start_date).date(), local_last_dt - timedelta(days=overlap))
            checks.append(
                RepairCheck(
                    record=record,
                    status="stale",
                    output_path=output_path,
                    first_date=first_date,
                    last_date=last_date,
                    repair_start_date=repair_start_dt.isoformat(),
                    merge_existing=True,
                )
            )
    finally:
        progress.close()
        if precheck_loader is not None:
            precheck_loader.close()
    return checks


def _run_parallel_symbol_downloads(
    asset_class: str,
    args: argparse.Namespace,
    output_dir: Path,
    tasks: list[tuple[SymbolRecord, str, bool, bool, object]],
    progress_desc: str,
    blacklist_symbols: set[str],
    blacklist_path: Path,
    blacklist_lock: threading.Lock,
    whitelist_symbols: set[str],
    whitelist_path: Path,
    whitelist_lock: threading.Lock,
    symbol_timeout_seconds: int | None = None,
    result_transformer: Callable[[DownloadResult, object], DownloadResult] | None = None,
) -> list[DownloadResult]:
    if not tasks:
        return []

    results: list[DownloadResult] = []
    completed = 0
    rate_limited_failures = 0
    abort_after = max(0, int(getattr(args, "rate_limit_abort_after", 20) or 0))
    request_rate_limiter = RequestRateLimiter(
        float(getattr(args, "request_interval", 0.0) or 0.0)
    )
    yfinance_session = _build_yfinance_rate_limited_session(request_rate_limiter)
    _warm_yfinance_session(yfinance_session, request_rate_limiter)
    quality_codes = {row['code'] for row in pending_requests(output_dir)}

    def worker(record, start_date, refresh, merge_existing):
        def download(observer=None):
            kwargs = {'source_page_observer': observer} if observer is not None else {}
            return _download_symbol(
                asset_class, record, output_dir, start_date, args.end_date, args.retries,
                refresh, merge_existing, blacklist_symbols, blacklist_path, blacklist_lock,
                whitelist_symbols, whitelist_path, whitelist_lock, request_rate_limiter,
                yfinance_session, symbol_timeout_seconds, **kwargs)
        if record.code not in quality_codes:
            return download()  # No repeated JSON reads for the healthy universe.
        with quality_attempt(output_dir, record.code, tail_only=False) as attempt:
            original = output_dir / f'{record.code}_features.parquet'
            try:
                _preserve_quality_original(original, output_dir)
            except (OSError, RuntimeError) as exc:
                attempt.failed = True
                return DownloadResult(asset_class, record.code, record.yahoo_symbol,
                    record.market, 'failed_preservation', 0, str(original),
                    message=f'Original evidence preservation failed: {type(exc).__name__}')
            result = download(attempt.observe_page)
            attempt.failed = str(result.status).startswith('failed')
            return result

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as executor:
        futures = {
            executor.submit(
                worker, record, start_date, refresh, merge_existing,
            ): (record, meta)
            for record, start_date, refresh, merge_existing, meta in tasks
        }

        progress = tqdm(total=len(futures), desc=progress_desc, unit="symbol")
        try:
            for future in as_completed(futures, timeout=None):
                record, meta = futures[future]
                try:
                    # as_completed yields only finished work. Its result()
                    # timeout never bounded the symbol; the worker now owns
                    # that monotonic request/retry budget.
                    result = future.result()
                except CancelledError:
                    continue

                if result_transformer is not None:
                    result = result_transformer(result, meta)
                results.append(result)
                completed += 1
                message = str(result.message or "").lower()
                if result.status == "failed" and ("429" in message or "too many requests" in message):
                    rate_limited_failures += 1
                progress.update(1)
                if abort_after and completed >= abort_after and rate_limited_failures == completed:
                    message = (
                        f"{asset_class}: Yahoo HTTP 429 rate limited all first {completed} completed requests; "
                        "abort remaining symbols to avoid a long doomed update"
                    )
                    print(f"[{progress_desc}] aborted: {message}", file=sys.stderr, flush=True)
                    for pending in futures:
                        if not pending.done():
                            pending.cancel()
                    raise YahooRateLimitedError(message)
        finally:
            progress.close()

    return results


def _preserve_quality_original(original: Path, output_dir: Path) -> None:
    if source_is_file(original):
        from stockagent.data.partitioned_parquet import resolve_source
        from stockagent.data.working_parquet import reference_path
        if reference_path(original).is_file():
            from stockagent.data.parquet_lineage import ParquetLineage
            with ParquetLineage(original) as source:
                lineage = source.identity
            evidence_dir = output_dir / '_quality_evidence' / lineage['files'][0]['sha256']
            evidence_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_json(evidence_dir / 'receipt.json', {
                'contract':'yahoo_quality_working_source_preservation_v1',
                'source_path':str(resolve_source(original)),
                'reference':json.loads(reference_path(original).read_bytes()),
                'source_byte_lineage':lineage,
                'observation_is_not_valid_price_proof':True})
            return
        # Preserve exact damaged/legacy bytes before a repair can rebuild an
        # incompatible grain. A repeated attempt reuses the same hash object.
        digest = sha256_file(original)
        evidence_dir = output_dir / '_quality_evidence' / digest
        evidence_dir.mkdir(parents=True, exist_ok=True)
        archived = evidence_dir / original.name
        if not path_exists(archived):
            shutil.copyfile(original, archived)
        if sha256_file(archived) != digest:
            raise RuntimeError('quality source preservation failed; no source overwrite allowed')
        atomic_write_json(evidence_dir / 'receipt.json', {
            'contract': 'yahoo_quality_original_preservation_v1',
            'original_name': original.name, 'sha256': digest,
            'bytes': archived.stat().st_size,
            'observation_is_not_valid_price_proof': True})


def _recover_legacy_crypto_daily(args: argparse.Namespace) -> dict:
    """Repair exact legacy day tables through the existing Yahoo quality queue."""
    from downloader.artifact_io import atomic_write_bytes
    from downloader.dataset_lock import exclusive_dataset_lock
    from downloader.quality_priority import MAX_ATTEMPTS, load_plan
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data.working_parquet import (
        SourceWorkingCapacityDeferred, reference_path, require_source_acquisition_capacity, store_table,
    )

    if args.mode != "repair" or args.asset != "crypto" or args.output_dir is not None:
        raise ValueError("legacy daily recovery requires --mode repair --asset crypto and the registered output root")
    start = date.fromisoformat(args.start_date)
    end = min(date.fromisoformat(args.end_date), datetime.now(timezone.utc).date() - timedelta(days=1))
    if end < start:
        raise ValueError("legacy daily recovery requires an elapsed UTC date range")

    output_dir = Path(args.output_root) / "crypto"
    plan_path = output_dir / "quality_priority_requests.json"
    report = {"contract": "yahoo_legacy_crypto_daily_recovery_v1", "provider_calls": 0, "results": []}
    with exclusive_dataset_lock(output_dir / ".quality_priority.lock", provider="yahoo",
                                timeout_seconds=0, storage_maintenance=False):
        plan = load_plan(output_dir)
        now = datetime.now(timezone.utc)
        selected = [row for row in plan["requests"] if row.get("state") in {
                    "legacy_daily_ready", "legacy_daily_retryable"}
                    and row.get("attempts", 0) < MAX_ATTEMPTS
                    and datetime.fromisoformat(row["expires_at_utc"]) > now]
        if len({row["code"] for row in selected}) != len(selected):
            raise ValueError("multiple eligible recovery aliases for the same legacy crypto file")
        session = None
        for row in selected:
            intent = row.get("legacy_daily_recovery")
            if not isinstance(intent, dict):
                raise ValueError("missing legacy daily recovery intent")
            code = row["code"]
            alias = str(intent.get("yahoo_symbol", ""))
            original_sha = str(intent.get("damaged_sha256", ""))
            proof_sha = str(intent.get("asset_identity_sha256", ""))
            if (row["reason"] != "structural_integrity_failure" or intent.get("interval") != "1d"
                    or not re.fullmatch(r"[A-Z0-9]{2,20}USD", code)
                    or not re.fullmatch(r"[A-Z0-9]{2,28}-USD", alias)
                    or any(not re.fullmatch(r"[a-f0-9]{64}", digest) for digest in (original_sha, proof_sha))):
                raise ValueError("invalid legacy crypto daily identity or grain")
            path = output_dir / f"{code}_features.parquet"
            identity = {"contract": report["contract"], "provider": "yahoo", "interval": "1d",
                        "yahoo_symbol": alias, "damaged_sha256": original_sha, "asset_identity_sha256": proof_sha}
            observation = {"code": code, "yahoo_symbol": alias, "interval": "1d",
                           "requested_start": start.isoformat(), "requested_end": end.isoformat()}
            call_made = False

            def verify_original() -> None:
                if path.is_symlink() or not path.is_file() or sha256_file(path) != original_sha:
                    raise ValueError("original legacy crypto bytes differ from the recovery intent")

            try:
                verify_original()
                ref = reference_path(path)
                if ref.is_file():
                    record = json.loads(ref.read_bytes())
                    if record.get("source_identity") != identity:
                        raise ValueError("legacy crypto working reference belongs to a different publication")
                    # The writer may have completed before its queue receipt.
                    # Reuse the exact sealed result without another chart call.
                    with ParquetSource(path) as saved:
                        table = saved.read()
                    observation["reused_existing_generation"] = True
                else:
                    require_source_acquisition_capacity(output_dir)
                    if session is None:
                        session = _build_yfinance_rate_limited_session(RequestRateLimiter(args.request_interval))
                    call_made = True
                    report["provider_calls"] += 1
                    raw_frame = _download_yahoo_chart_frame(
                        symbol=alias, start_date=start.isoformat(),
                        end_date_exclusive=(end + timedelta(days=1)).isoformat(), interval="1d",
                        session=session, verify_crypto_identity=True,
                    )
                    frame = _normalize_download_frame(raw_frame, daily=True)
                    if not frame.is_empty():
                        if not REPAIR_REQUIRED_COLUMNS.issubset(frame.columns):
                            missing = sorted(REPAIR_REQUIRED_COLUMNS - set(frame.columns))
                            raise ValueError(f"Yahoo daily source missing columns: {missing}")
                        observation["returned_first_date"], observation["returned_last_date"] = _frame_date_bounds(frame)
                        # The chart can append a current quote beyond period2.
                        # Only complete UTC dates in the requested window can
                        # become rows of this historical daily generation.
                        window = frame.filter(pl.col("date").dt.date().is_between(start, end))
                        observation["out_of_window_rows"] = frame.height - window.height
                        frame = window
                    if frame.is_empty():
                        row["state"] = "waiting_verified_backup"
                        observation["source_status"] = "no_daily_rows"
                        table = None
                    else:
                        first, last = _frame_date_bounds(frame)
                        if first is None or last is None:
                            raise ValueError("Yahoo daily source date bounds unavailable after window filtering")
                        prices = [pl.col(column) for column in ("open", "max", "min", "close", "adjclose")]
                        invalid = [~price.is_finite().fill_null(False) | (price <= 0) for price in prices]
                        volume = pl.col("Trading_Volume")
                        invalid.extend((pl.col("max") < pl.max_horizontal("open", "min", "close"),
                                        pl.col("min") > pl.min_horizontal("open", "close"),
                                        (~volume.is_finite() | (volume < 0)).fill_null(False)))
                        if frame.select(pl.any_horizontal(invalid).any()).item():
                            raise ValueError("Yahoo daily source failed OHLCV validation")
                        _preserve_quality_original(path, output_dir)
                        table = _prepare_arrow_table_for_write(frame)
                        table = table.replace_schema_metadata({
                            PARQUET_META_SOURCE_KEY: b"yahoo", PARQUET_META_ASSET_CLASS_KEY: b"crypto",
                            PARQUET_META_REQUESTED_START_KEY: start.isoformat().encode(),
                            PARQUET_META_REQUESTED_END_KEY: end.isoformat().encode(),
                            PARQUET_META_CHECKED_THROUGH_KEY: end.isoformat().encode(),
                            PARQUET_META_FIRST_DATE_KEY: first.encode(), PARQUET_META_LAST_DATE_KEY: last.encode(),
                            PARQUET_META_WRITE_TS_UTC_KEY: datetime.now(timezone.utc).isoformat().encode(),
                            b"stockagent.yahoo_interval": b"1d", b"stockagent.yahoo_symbol": alias.encode(),
                        })
                        store_table(path, table, source_identity=identity, before_commit=verify_original)
                        with ParquetSource(path) as saved:
                            if not saved.read().equals(table, check_metadata=True):
                                raise ValueError("legacy crypto daily generation readback differs")
                if table is not None:
                    metadata = table.schema.metadata
                    observation.update(source_status="daily_history_readback_verified", rows=table.num_rows,
                                       requested_start=metadata[PARQUET_META_REQUESTED_START_KEY].decode(),
                                       requested_end=metadata[PARQUET_META_REQUESTED_END_KEY].decode(),
                                       first_date=metadata[PARQUET_META_FIRST_DATE_KEY].decode(),
                                       last_date=metadata[PARQUET_META_LAST_DATE_KEY].decode(),
                                       source_sha256=json.loads(ref.read_bytes())["source_sha256"])
                    row["state"] = "daily_history_readback_verified"
            except SourceWorkingCapacityDeferred:
                observation["source_status"] = "capacity_deferred"
                report["results"].append(observation)
                break
            except HTTPError as error:
                observation.update(source_status="source_unavailable" if error.code == 404 else "http_error",
                                   http_status=error.code)
                row["state"] = "waiting_verified_backup" if error.code == 404 else "legacy_daily_retryable"
            except (OSError, RuntimeError, KeyError, TypeError, ValueError) as error:
                observation.update(source_status="verification_deferred", error_type=type(error).__name__,
                                   message=str(error)[:220])
                row["state"] = "waiting_verified_backup"
            if call_made:
                row["attempts"] = row.get("attempts", 0) + 1
            if row["state"] == "legacy_daily_retryable" and row["attempts"] >= MAX_ATTEMPTS:
                row["state"] = "retry_exhausted"
            observation.update(observed_at_utc=datetime.now(timezone.utc).isoformat(),
                               provider_calls=int(call_made), state=row["state"])
            row.setdefault("history", []).append(observation)
            atomic_write_bytes(plan_path, (json.dumps(plan, ensure_ascii=False, indent=2) + "\n").encode(),
                               durable=True, mode=0o600)
            report["results"].append(observation)
            if observation.get("http_status") in {401, 403, 429}:
                break
    return report


def _transform_repair_result(
    result: DownloadResult,
    check: RepairCheck,
    *,
    output_dir: Path,
) -> DownloadResult:
    if result.status == "updated":
        if check.status == "new_symbol":
            result.status = "new_symbol_repaired"
        elif check.status == "schema_mismatch":
            result.status = "schema_repaired"
        else:
            result.status = "repaired"
        return result

    terminal_unavailable = result.status == "not_found"
    if (
        result.status == "failed"
        and result.message
        and _captured_indicates_unavailable(result.message.lower())
    ):
        result.status = "not_found"
        terminal_unavailable = True

    if check.status == "historical_head_extension" and source_is_file(check.output_path):
        # A 1900-start retry failing does not invalidate already captured
        # 2000+ observations, particularly for delisted symbols.  Keep their
        # rows in the persisted report and distinguish a missing *extension*
        # from a missing local dataset.
        result.output_path = str(check.output_path)
        result.rows = _read_parquet_row_count(check.output_path)
        result.first_date = check.first_date
        result.last_date = check.last_date
        result.checked_through_date = check.checked_through_date
        if terminal_unavailable:
            result.status = "history_extension_unavailable"
        elif result.status == "empty":
            result.status = "history_extension_no_new_rows"
        elif result.status == "failed":
            result.status = "history_extension_retry"
        return result

    if terminal_unavailable and check.status in QUARANTINE_ELIGIBLE_PRECHECK_STATUSES:
        original_message = str(result.message or "Yahoo confirmed unavailable")
        reason = (
            f"fresh repair returned terminal unavailable; {original_message}; "
            f"precheck_message={check.message!r}"
        )
        try:
            quarantined = _quarantine_unverified_yahoo_file(
                output_dir=output_dir,
                record=check.record,
                original_path=check.output_path,
                precheck_status=check.status,
                reason=reason,
            )
        except Exception as exc:
            result.status = "failed_quarantine"
            result.message = (
                f"{original_message}; failed to quarantine unverified existing "
                f"Yahoo parquet: {type(exc).__name__}: {exc}"
            )
            return result
        if quarantined is not None:
            result.output_path = None
            result.message = (
                f"{original_message}; quarantined_unverified_yahoo={quarantined}"
            )
        return result

    if result.status == "empty":
        result.status = "still_stale"
        if check.last_date:
            result.message = (
                f"No newer rows returned; local last date remains {check.last_date}"
            )
    return result


def _repair_asset_class(asset_class: str, args: argparse.Namespace) -> dict[str, int]:
    output_dir = _resolve_asset_output_dir(args, asset_class)
    output_dir.mkdir(parents=True, exist_ok=True)
    blacklist_path = _blacklist_file_path(output_dir)
    whitelist_path = _whitelist_file_path(output_dir)
    blacklist_symbols = _load_blacklist(blacklist_path)
    whitelist_symbols = _load_whitelist(whitelist_path)
    blacklist_lock = threading.Lock()
    whitelist_lock = threading.Lock()

    resolution = _resolve_symbol_resolution(asset_class, args)
    records = prioritize_records(resolution.scheduled_records, output_dir, tail_only=False)
    if not records:
        raise RuntimeError(f"No symbols resolved for asset class: {asset_class}")

    requested_target_end_dt = _parse_date(args.end_date or _today_str()).date()
    effective_target_end_dt = _effective_repair_target_end_date(asset_class, args)
    adjustment_reason = _daily_update_target_adjustment_reason(
        asset_class,
        requested_target_end_dt,
        effective_target_end_dt,
    )
    if adjustment_reason is not None:
        print(
            f"[{_mode_label(args)}] asset={asset_class} effective_target_end={effective_target_end_dt.isoformat()} "
            f"requested_end={requested_target_end_dt.isoformat()} reason={adjustment_reason}"
        )

    _write_symbol_manifest(
        output_dir,
        resolution.manifest_records,
        asset_class=asset_class,
        excluded_records=resolution.excluded_records,
    )
    if resolution.active_discovery_symbols:
        active_listing_candidates: set[str] = set()
        for record in records:
            if _is_delisted_record(record):
                continue
            candidates = _candidate_symbol_keys(asset_class, record)
            if candidates & resolution.active_discovery_symbols:
                active_listing_candidates.update(candidates)
        _clear_blacklist_candidates(
            blacklist_symbols=blacklist_symbols,
            blacklist_path=blacklist_path,
            candidates=active_listing_candidates,
            reason="active listing discovery",
        )

    checks = _resolve_repair_plan(asset_class, args, records, output_dir, new_codes=resolution.new_codes)
    removed_delisted_codes = {
        check.record.code
        for check in checks
        if check.status in {"delisted_no_history", "delisted_removed"}
    }
    if removed_delisted_codes:
        _write_symbol_manifest(
            output_dir,
            [record for record in resolution.manifest_records if record.code not in removed_delisted_codes],
            asset_class=asset_class,
            excluded_records=resolution.excluded_records,
        )

    status_counts: dict[str, int] = {}
    pending = [check for check in checks if check.repair_start_date is not None]
    if _is_incremental_mode(args):
        # Due tail refresh is time-sensitive. Audited historical rechecks stay
        # ahead of other backfills, but must not delay ordinary stale symbols.
        pending.sort(key=lambda check: check.status not in {'stale', 'new_symbol'})
    for check in checks:
        status_counts[check.status] = status_counts.get(check.status, 0) + 1

    quality_codes = {row['code'] for row in pending_requests(output_dir)}
    if getattr(args, "retry_blacklisted_repair_symbols", False) or quality_codes:
        retry_candidates: set[str] = set()
        for check in checks:
            if check.repair_start_date is not None:
                if not getattr(args, 'retry_blacklisted_repair_symbols', False) and check.record.code not in quality_codes:
                    continue
                for cand in _candidate_symbols_for_record(asset_class, check.record):
                    if cand:
                        retry_candidates.add(cand.upper())
        _clear_blacklist_candidates(
            blacklist_symbols=blacklist_symbols,
            blacklist_path=blacklist_path,
            candidates=retry_candidates,
            reason="pending repair symbols",
        )

    needs_update = sum(
        status_counts.get(status, 0)
        for status in (
            "missing",
            "new_symbol",
            "stale",
            "empty",
            "broken",
            "schema_mismatch",
            "metadata_invalid",
            "historical_start_unverified",
            "quality_recheck",
        )
    )
    print(
        f"[repair] asset={asset_class} up_to_date={status_counts.get('current', 0)} "
        f"needs_update={needs_update} stale={status_counts.get('stale', 0)} "
        f"missing={status_counts.get('missing', 0)} new_symbol={status_counts.get('new_symbol', 0)} "
        f"broken={status_counts.get('broken', 0)} schema_mismatch={status_counts.get('schema_mismatch', 0)} "
        f"metadata_invalid={status_counts.get('metadata_invalid', 0)} "
        f"historical_unverified={status_counts.get('historical_start_unverified', 0)} "
        f"delisted_skip={status_counts.get('delisted_skip', 0)} "
        f"delisted_no_history={status_counts.get('delisted_no_history', 0)} "
        f"delisted_removed={status_counts.get('delisted_removed', 0)} "
        f"not_found_skip={status_counts.get('not_found_skip', 0)} "
        f"lagging_skip={status_counts.get('lagging_skip', 0)}"
    )
    target_end = effective_target_end_dt.isoformat()
    oldest_date, newest_date, lag_days, tracked = _summarize_repair_coverage(checks, target_end)
    if oldest_date and newest_date and lag_days is not None:
        print(
            f"[repair] asset={asset_class} local_range={oldest_date}..{newest_date} "
            f"latest_lag_days={lag_days} tracked={tracked}"
        )
    else:
        print(f"[repair] asset={asset_class} local_range=n/a tracked=0")

    def _repair_result_transform(result: DownloadResult, meta: object) -> DownloadResult:
        check = meta
        assert isinstance(check, RepairCheck)
        return _transform_repair_result(result, check, output_dir=output_dir)

    repair_tasks = [
        (check.record, check.repair_start_date, True, check.merge_existing, check)
        for check in pending
        if check.repair_start_date is not None
    ]
    results = _run_parallel_symbol_downloads(
        asset_class=asset_class,
        args=args,
        output_dir=output_dir,
        tasks=repair_tasks,
        progress_desc=f"repair:{asset_class}",
        blacklist_symbols=blacklist_symbols,
        blacklist_path=blacklist_path,
        blacklist_lock=blacklist_lock,
        whitelist_symbols=whitelist_symbols,
        whitelist_path=whitelist_path,
        whitelist_lock=whitelist_lock,
        symbol_timeout_seconds=args.repair_symbol_timeout_seconds or None,
        result_transformer=_repair_result_transform,
    )

    if results:
        _write_download_artifacts(
            output_dir,
            asset_class,
            results,
            manifest_codes={record.code for record in resolution.manifest_records},
        )
    repair_report_path = output_dir / "repair_report.csv"
    repair_report_columns = [
        "code",
        "yahoo_symbol",
        "precheck_status",
        "first_date",
        "last_date",
        "checked_through_date",
        "repair_start_date",
        "output_path",
        "message",
    ]
    repair_report_rows = [
        {
            "code": check.record.code,
            "yahoo_symbol": check.record.yahoo_symbol,
            "precheck_status": check.status,
            "first_date": check.first_date,
            "last_date": check.last_date,
            "checked_through_date": check.checked_through_date,
            "repair_start_date": check.repair_start_date,
            "output_path": str(check.output_path),
            "message": check.message,
        }
        for check in checks
    ]
    repair_report_frame = _report_frame_from_rows(repair_report_rows, repair_report_columns)
    atomic_write_text(repair_report_path, repair_report_frame.write_csv())

    # Post-repair coverage: compute entirely from in-memory data; no second disk scan.
    post_oldest, post_newest, post_lag_days, post_tracked = _summarize_post_repair_coverage(
        checks, results, target_end
    )
    if post_oldest and post_newest and post_lag_days is not None:
        print(
            f"[repair] asset={asset_class} post_repair_range={post_oldest}..{post_newest} "
            f"latest_lag_days={post_lag_days} tracked={post_tracked}"
        )

    final_counts = dict(status_counts)
    for result in results:
        final_counts[result.status] = final_counts.get(result.status, 0) + 1
    return final_counts


def _download_asset_class(asset_class: str, args: argparse.Namespace) -> dict[str, int]:
    output_dir = _resolve_asset_output_dir(args, asset_class)
    output_dir.mkdir(parents=True, exist_ok=True)
    blacklist_path = _blacklist_file_path(output_dir)
    whitelist_path = _whitelist_file_path(output_dir)
    blacklist_symbols = _load_blacklist(blacklist_path)
    whitelist_symbols = _load_whitelist(whitelist_path)
    blacklist_lock = threading.Lock()
    whitelist_lock = threading.Lock()

    resolution = _resolve_symbol_resolution(asset_class, args)
    records = resolution.scheduled_records
    if not records:
        raise RuntimeError(f"No symbols resolved for asset class: {asset_class}")

    _write_symbol_manifest(
        output_dir,
        resolution.manifest_records,
        asset_class=asset_class,
        excluded_records=resolution.excluded_records,
    )
    download_tasks = [(record, args.start_date, args.refresh, False, None) for record in records]
    results = _run_parallel_symbol_downloads(
        asset_class=asset_class,
        args=args,
        output_dir=output_dir,
        tasks=download_tasks,
        progress_desc=f"download:{asset_class}",
        blacklist_symbols=blacklist_symbols,
        blacklist_path=blacklist_path,
        blacklist_lock=blacklist_lock,
        whitelist_symbols=whitelist_symbols,
        whitelist_path=whitelist_path,
        whitelist_lock=whitelist_lock,
    )

    results.sort(key=lambda item: item.code)
    _write_download_artifacts(
        output_dir,
        asset_class,
        results,
        manifest_codes={record.code for record in resolution.manifest_records},
    )

    counts: dict[str, int] = {}
    for result in results:
        counts[result.status] = counts.get(result.status, 0) + 1
    return counts


def _run_one_asset(asset_class: str, args: argparse.Namespace) -> tuple[str, dict[str, int], float]:
    started = time.perf_counter()
    output_dir = _resolve_asset_output_dir(args, asset_class)
    require_source_acquisition_capacity(output_dir)
    print(f"[{args.mode}] asset={asset_class} start={args.start_date} end={args.end_date}")
    if _is_incremental_mode(args):
        if _asset_output_is_bootstrap_empty(output_dir):
            print(f"[{_mode_label(args)}] asset={asset_class} bootstrap empty output; switching to download mode")
            download_args = argparse.Namespace(**vars(args))
            download_args.mode = "download"
            counts = _download_asset_class(asset_class, download_args)
        else:
            counts = _repair_asset_class(asset_class, args)
    elif args.mode == "repair":
        counts = _repair_asset_class(asset_class, args)
    else:
        counts = _download_asset_class(asset_class, args)
    from stockagent.data.working_parquet import migrate_existing_tables
    migration = migrate_existing_tables(discover_sources(output_dir),
        source_identity={'provider':'yahoo','asset_class':asset_class,'contract':'local_working_migration_v1'})
    if migration['migrated'] or migration['issues']:
        print(json.dumps({'event':'local_storage_migration','provider':'yahoo','asset_class':asset_class,
            'provider_calls':0,'migrated':len(migration['migrated']),'issues':len(migration['issues'])}),flush=True)
    elapsed = time.perf_counter() - started
    print(f"[{args.mode}] completed asset={asset_class} elapsed_seconds={elapsed:.3f} status_counts={counts}")
    return asset_class, counts, elapsed


def main() -> None:
    # Cap all socket operations (including DNS via getaddrinfo on supported platforms)
    # so any single blocking call can't hang the process indefinitely.
    socket.setdefaulttimeout(30)
    args = parse_args()
    from stockagent.data_sync.yahoo_workspace_guard import yahoo_writer_guard
    # The root summary is written even when an explicit output-dir is used.
    with yahoo_writer_guard(args.output_root, getattr(args, 'output_dir', None)):
        _run_with_workspace_guard(args)


def _run_with_workspace_guard(args: argparse.Namespace) -> None:
    if args.request_interval is not None and args.request_interval < 0.0:
        raise ValueError("--request-interval must be >= 0")
    args.request_interval = resolve_request_interval(
        "yahoo_finance",
        args.request_interval,
    )
    print(f"[yahoo] {describe_rate_limit('yahoo_finance', args.request_interval)}")
    if getattr(args, "repair_legacy_crypto_daily", False):
        report = _recover_legacy_crypto_daily(args)
        print(json.dumps(report, ensure_ascii=False))
        if args.fail_on_any_error and any(row["source_status"] != "daily_history_readback_verified"
                                          for row in report["results"]):
            raise SystemExit(1)
        return
    asset_classes = list(ASSET_CLASSES) if args.asset == "all" else [args.asset]
    summaries: dict[str, dict[str, int]] = {}
    asset_elapsed_seconds: dict[str, float] = {}

    asset_workers = max(1, int(args.asset_workers))
    asset_progress = tqdm(total=len(asset_classes), desc=f"{args.mode}:assets", unit="asset")
    try:
        if len(asset_classes) == 1 or asset_workers == 1:
            for asset_class in asset_classes:
                key, counts, elapsed = _run_one_asset(asset_class, args)
                summaries[key] = counts
                asset_elapsed_seconds[key] = elapsed
                asset_progress.update(1)
        else:
            with ThreadPoolExecutor(max_workers=min(asset_workers, len(asset_classes))) as executor:
                futures = {executor.submit(_run_one_asset, asset_class, args): asset_class for asset_class in asset_classes}
                for future in as_completed(futures):
                    key, counts, elapsed = future.result()
                    summaries[key] = counts
                    asset_elapsed_seconds[key] = elapsed
                    asset_progress.update(1)
    except YahooRateLimitedError as exc:
        print(f"[{args.mode}] aborted: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(str(exc)) from exc
    finally:
        asset_progress.close()

    if args.mode == "download":
        summary_name = "download_summary.json"
    elif args.mode == "repair":
        summary_name = "repair_summary.json"
    elif args.mode == "incremental":
        summary_name = "incremental_update_summary.json"
    else:
        summary_name = "daily_update_summary.json"
    summary_path = Path(args.output_root) / summary_name
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(summary_path, summaries)
    # The daily runner invokes US stocks and forex separately. Preserve each
    # asset's result instead of letting the later invocation replace the only
    # durable summary with its own one-asset dictionary.
    for asset_class, counts in summaries.items():
        source_summary = {
            "schema_version": 1,
            "mode": args.mode,
            "asset_class": asset_class,
            "end_date": args.end_date,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "elapsed_seconds": round(asset_elapsed_seconds[asset_class], 3),
            "status_counts": counts,
            "acquisition_contract": acquisition_contract(asset_class),
        }
        if getattr(args, "run_id", None):
            source_summary["run_id"] = str(args.run_id)
        if args.mode == "daily-update":
            report = _resolve_asset_output_dir(args, asset_class) / "download_report.csv"
            if report.is_file():
                try:
                    stored = _read_csv_frame(report)
                    if {"output_path", "last_date"} <= set(stored.columns):
                        source_summary["observed_last_date"] = stored.filter(
                            (pl.col("output_path") != "") & (pl.col("last_date") != "")
                        ).get_column("last_date").max()
                except (OSError, pl.exceptions.PolarsError):
                    source_summary["observed_last_date"] = None
        atomic_write_json(
            summary_path.with_name(f"{summary_path.stem}.{asset_class}.json"),
            source_summary,
        )
    failures = []
    for asset_class, counts in summaries.items():
        reason = download_counts_failure_reason(counts)
        if reason:
            failures.append(f"{asset_class}: {reason}")
        if args.fail_on_any_error:
            unresolved = sum(
                int(count or 0)
                for status, count in counts.items()
                if str(status).startswith("failed") or status == "still_stale"
            )
            if unresolved:
                failures.append(
                    f"{asset_class}: strict gate found {unresolved} unresolved final symbols"
                )
    if failures:
        raise SystemExit("; ".join(failures))


if __name__ == "__main__":
    raise SystemExit(run_source_cli(main))
