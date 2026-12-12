"""Build a receipt-backed, exact Taiwan corporate-action entitlement ledger.

The exchange ex-date archive proves that a price-basis transition happened.
For listed/OTC companies, MOPS is the issuer-owned source for the actual cash,
stock, subscription, record, and cash-payment terms.  This downloader joins
those two independent official sources and refuses to call a missing issuer
announcement a zero distribution.

The raw cache is deliberately request-shaped and immutable.  A repair run can
therefore resume tens of thousands of historical issuer queries without
silently accepting a partial archive.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timezone
import dis
import hashlib
from io import BytesIO
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterable, Mapping
from types import CodeType, FunctionType
from zoneinfo import ZoneInfo

import bs4
from bs4 import BeautifulSoup
import polars as pl
try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
from stockagent.data.working_parquet import path_exists, source_is_file, source_name
import requests
import soupsieve


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.common import describe_rate_limit
from downloader.artifact_io import atomic_write_bytes, atomic_write_json, atomic_write_parquet
from downloader.download_tw_public_data import (
    _configure_tw_public_rate_limiter,
    _discard_http_session,
    _global_tw_public_rate_limiter,
    _http_session,
    _mops_handshake_alert, _mops_system_tls_response,
)


MOPS_BASE = "https://mopsov.twse.com.tw/mops/web"
MOPS_LIST_URL = f"{MOPS_BASE}/ajax_t108sb19"
MOPS_DETAIL_URL = f"{MOPS_BASE}/ajax_t108sb22"
MOPS_BULK_DIVIDEND_URL = f"{MOPS_BASE}/ajax_t108sb27"
MOPS_STOCK_DELIVERY_URL = f"{MOPS_BASE}/ajax_t59sb09"
TWSE_ETF_DIVIDEND_URL = "https://www.twse.com.tw/zh/ETFortune/dividendList"
TWSE_ETF_DIVIDEND_ALTERNATE = "https://wwwc.twse.com.tw/zh/ETFortune/dividendList"
TPEX_ETF_DIVIDEND_URL = "https://info.tpex.org.tw/api/etfExDiv"
SCHEMA_VERSION = 5
PARSER_CONTRACT_VERSION = 4
ETF_PARSER_CONTRACT_VERSION = 1


def _loaded_code_identity(code: CodeType) -> str:
    """Stable loaded semantics, independent of paths and marshal interning.

    ``marshal.dumps(code)`` differs between source, pyc and __main__ loading.
    Canonicalize instructions, signatures, exception tables and typed constants
    recursively; filenames/line tables do not affect parsing. Never read a newer
    on-disk file to label code this process loaded earlier.
    """
    def canonical(value: Any) -> Any:
        if isinstance(value, CodeType):
            return ["code", value.co_code.hex(), value.co_exceptiontable.hex(),
                    value.co_argcount, value.co_posonlyargcount, value.co_kwonlyargcount,
                    value.co_nlocals, value.co_stacksize, value.co_flags,
                    value.co_name, value.co_qualname, value.co_names, value.co_varnames,
                    value.co_freevars, value.co_cellvars, [canonical(c) for c in value.co_consts]]
        if isinstance(value, (tuple, frozenset)):
            items = [canonical(item) for item in value]
            if isinstance(value, frozenset):
                items.sort(key=lambda item: json.dumps(item, sort_keys=True))
            return [type(value).__name__, items]
        if isinstance(value, bytes):
            return ["bytes", value.hex()]
        if isinstance(value, float):
            return ["float", value.hex()]
        if isinstance(value, complex):
            return ["complex", value.real.hex(), value.imag.hex()]
        if value is Ellipsis:
            return ["ellipsis"]
        if value is None or isinstance(value, (str, bool, int)):
            return [type(value).__name__, value]
        raise TypeError(f"unsupported loaded code constant: {type(value).__name__}")
    return hashlib.sha256(json.dumps(canonical(code), separators=(",", ":")).encode()).hexdigest()


# Fingerprint the code actually executing, not a file another process may edit
# after import. All local parser helpers/constants belong to this module. A
# conservative module-wide invalidation is cheap compared with reparsing HTML.
_LOADED_MODULE_SHA256 = _loaded_code_identity(sys._getframe().f_code)
_BULK_PARSE_CACHE_VERSION = 2
_BULK_PARSE_CACHE_MAX_BYTES = 64 << 20
SYMBOL_PATTERN = re.compile(r"[0-9A-Z]{4,6}")
DETAIL_BUTTON_PATTERN = re.compile(
    r'DATE1\.value="(?P<date>[0-9]{8})";'
    r'document\.t108sb22_fm1\.SEQ_NO\.value="(?P<seq>[0-9]+)";'
    r'document\.t108sb22_fm1\.COMP\.value="(?P<symbol>[0-9A-Z]+)"'
)


_RAW_RECEIPT_REQUESTS: dict[Path, dict[str, Any]] = {}
_RAW_RECEIPT_REQUESTS_LOCK = threading.Lock()


def _reset_raw_receipt_requests() -> None:
    with _RAW_RECEIPT_REQUESTS_LOCK:
        _RAW_RECEIPT_REQUESTS.clear()


@dataclass(frozen=True, slots=True)
class ListingKey:
    market: str
    symbol: str
    roc_year: int


@dataclass(frozen=True, slots=True)
class DetailKey:
    market: str
    symbol: str
    announcement_date: date
    sequence: int


@dataclass(frozen=True, slots=True)
class BulkDividendKey:
    market: str
    roc_year: int


@dataclass(frozen=True, slots=True)
class StockDeliveryDetailKey:
    market: str
    symbol: str
    roc_year: int
    announcement_date: date
    sequence: int
    subject: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download issuer-announced Taiwan corporate-action terms and "
            "cash-payment dates from MOPS."
        )
    )
    parser.add_argument("--output-dir", type=Path, default=Path("data_tw_public"))
    parser.add_argument(
        "--reference",
        type=Path,
        default=None,
        help="Defaults to OUTPUT_DIR/tw_corporate_action_reference.parquet.",
    )
    parser.add_argument(
        "--universe-report",
        type=Path,
        default=None,
        help="Defaults to OUTPUT_DIR/stocks/official_symbol_build_report.csv.",
    )
    parser.add_argument("--start-date", default="2005-01-01")
    parser.add_argument("--end-date", default=date.today().isoformat())
    parser.add_argument("--retained-source-dir", type=Path, action="append", default=[],
                        help="Import only hash-verified retained official responses for missing events.")
    parser.add_argument("--same-session-receipt-dir", type=Path,
                        help="Accepted native execution-actions output; reuse identical dated MOPS requests only.")
    parser.add_argument("--finlab-etf-corroboration-root", type=Path,
                        help="Existing private FinLab owner root; verify retained TWSE ETF terms in daily mode.")
    parser.add_argument(
        "--mode",
        choices=("rebuild", "repair", "daily"),
        default="repair",
        help=(
            "Controls refresh receipts for mutable MOPS announcements. Past "
            "years use stable immutable receipts; daily refreshes the current "
            "and prior disclosure years at the requested end date."
        ),
    )
    parser.add_argument("--timeout", type=int, default=45)
    parser.add_argument("--retries", type=int, default=4)
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Concurrent MOPS requests; a shared limiter still enforces request-interval.",
    )
    parser.add_argument(
        "--request-interval",
        type=float,
        default=None,
        help="Provider-global request interval; default follows project 10 req/s policy.",
    )
    parser.add_argument(
        "--max-list-requests",
        type=int,
        default=0,
        help="Positive values are an explicit incomplete smoke run.",
    )
    parser.add_argument(
        "--max-detail-requests",
        type=int,
        default=0,
        help="Positive values are an explicit incomplete smoke run.",
    )
    return parser.parse_args()


def _sha256_bytes(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _file_receipt(path: Path) -> dict[str, Any]:
    if path.suffix == ".parquet":
        from stockagent.data.working_parquet import byte_object_receipt
        return byte_object_receipt(path)
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return {
        "path": str(path),
        "size": int(path.stat().st_size),
        "sha256": digest.hexdigest(),
    }


def _write_bytes_atomic(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = tempfile.NamedTemporaryFile(
        prefix=f".{source_name(path)}.", suffix=".tmp", dir=path.parent, delete=False
    )
    temporary = Path(handle.name)
    try:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
        handle.close()
        os.replace(temporary, path)
    finally:
        if not handle.closed:
            handle.close()
        temporary.unlink(missing_ok=True)


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    _write_bytes_atomic(
        path,
        (
            json.dumps(
                payload,
                ensure_ascii=True,
                indent=2,
                sort_keys=True,
                default=str,
            )
            + "\n"
        ).encode("utf-8"),
    )


def _write_parquet_atomic(frame: pl.DataFrame, path: Path) -> None:
    """Replace a canonical parquet only after a complete file is durable."""

    from stockagent.data.working_parquet import write_working_parquet
    return write_working_parquet(path,frame)


def _record_raw_receipt_request(
    path: Path,
    *,
    url: str,
    data: dict[str, str],
    content: bytes,
    method: str = "POST",
) -> None:
    request = {
        "url": str(url),
        "data": {str(key): str(value) for key, value in sorted(data.items())},
    }
    if method != "POST":
        request["method"] = method
    observed = {
        "request": request,
        "response_size": len(content),
        "response_sha256": _sha256_bytes(content),
    }
    with _RAW_RECEIPT_REQUESTS_LOCK:
        existing = _RAW_RECEIPT_REQUESTS.get(path)
        if existing is not None and existing != observed:
            raise RuntimeError(
                f"raw MOPS receipt request or response changed during build: {path}"
            )
        _RAW_RECEIPT_REQUESTS[path] = observed


def _raw_receipt_manifest_bytes(*, output_dir: Path) -> tuple[bytes, int]:
    """Bind every used POST request to the exact response bytes."""

    with _RAW_RECEIPT_REQUESTS_LOCK:
        requests_by_path = dict(_RAW_RECEIPT_REQUESTS)
    lines: list[bytes] = []
    for path in sorted(requests_by_path, key=lambda value: str(value)):
        try:
            relative_path = path.relative_to(output_dir)
        except ValueError as exc:
            raise ValueError(f"raw MOPS receipt is outside output_dir: {path}") from exc
        receipt = _file_receipt(path)
        observed = requests_by_path[path]
        if (
            receipt["size"] != observed["response_size"]
            or receipt["sha256"] != observed["response_sha256"]
        ):
            raise RuntimeError(
                "raw MOPS response changed after it was parsed: "
                f"{relative_path.as_posix()}"
            )
        request = observed["request"]
        canonical_request = json.dumps(
            request,
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        row = {
            "path": relative_path.as_posix(),
            "request": request,
            "request_sha256": _sha256_bytes(canonical_request),
            "response_size": observed["response_size"],
            "response_sha256": observed["response_sha256"],
        }
        lines.append(
            json.dumps(
                row,
                ensure_ascii=True,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
            + b"\n"
        )
    return b"".join(lines), len(lines)


def _write_content_addressed_receipt_manifest(
    *,
    output_dir: Path,
    raw_root: Path,
) -> dict[str, Any]:
    content, entries = _raw_receipt_manifest_bytes(output_dir=output_dir)
    digest = _sha256_bytes(content)
    path = raw_root / "manifests" / f"{digest}.jsonl"
    if path_exists(path):
        if path.read_bytes() != content:
            raise RuntimeError(f"content-addressed manifest collision: {path}")
    else:
        _write_bytes_atomic(path, content)
    receipt = _file_receipt(path)
    receipt.update(
        {
            "relative_path": path.relative_to(output_dir).as_posix(),
            "entries": entries,
        }
    )
    return receipt


def _raw_path(raw_root: Path, kind: str, identity: str) -> Path:
    return raw_root / kind / f"{identity}.html"


def _mops_throttle_response(content: bytes) -> bool:
    """Recognize MOPS's HTTP-200 rate-limit body before it poisons receipts."""

    lowered = content.lower()
    return any(
        marker in lowered
        for marker in (
            b"overrun -",
            b"too many query requests",
            "查詢過於頻繁".encode("utf-8"),
        )
    )


def _public_access_denial_response(content: bytes) -> bool:
    """TWSE can return HTTP 200 containing a WAF page, not market data."""
    lowered = content.lower()
    return any(marker in lowered for marker in (
        b"for security reasons, this page can not be accessed",
        "因為安全性考量，您所執行的頁面無法呈現".encode("utf-8"),
    ))


_DOCUMENT_START = re.compile(rb"<html(?=[\s>])", re.IGNORECASE)
_DOCUMENT_END = re.compile(rb"</html\s*>\s*\Z", re.IGNORECASE)
_TWSE_MAINTENANCE_TITLE = re.compile(
    rb"<title\b[^>]*>\s*" + "網站維護中".encode("utf-8") + rb"[^<]*</title>",
    re.IGNORECASE,
)


class OfficialTemporaryResponse(RuntimeError):
    """An official report is unavailable, distinct from access denial."""


def _official_response_problem(content: bytes, *, url: str) -> str | None:
    # An access refusal has priority even when its HTML is itself incomplete.
    # Do not classify a denied response as a transport failover candidate.
    if _mops_throttle_response(content) or _public_access_denial_response(content):
        return "throttle/access-denial"
    if not content or content.isspace():
        return "empty body"
    # TWSE uses the same 200/maintenance interstitial on JSON listings
    # (including share-replacement TWTAUU) and HTML reports. Classify the
    # exchange's explicit title, not arbitrary HTML or a changed report schema.
    if url.startswith(("https://www.twse.com.tw/", "https://wwwc.twse.com.tw/")) and (
            _TWSE_MAINTENANCE_TITLE.search(content[:4096])):
        return "maintenance"
    if url in (MOPS_BULK_DIVIDEND_URL, TWSE_ETF_DIVIDEND_URL, TWSE_ETF_DIVIDEND_ALTERNATE):
        header = content[:4096]
        # Published responses for these two reports carry a full HTML frame.
        # Do not accept a dropped tail (even after a complete table row) as a
        # smaller report. Other endpoints legitimately return HTML fragments.
        if _DOCUMENT_START.search(header) and not _DOCUMENT_END.search(content[-4096:]):
            return "truncated HTML"
    return None


def _retain_rejected_source_response(path: Path, content: bytes) -> None:
    """Keep failed bytes without admitting them to a successful raw manifest."""

    rejected = path.parent / "rejected" / f"{_sha256_bytes(content)}.response"
    if not path_exists(rejected):
        _write_bytes_atomic(rejected, content)
    elif rejected.read_bytes() != content:
        raise RuntimeError(f"rejected-response hash collision: {rejected}")


def _cached_or_post(
    path: Path,
    *,
    url: str,
    data: dict[str, str],
    timeout: int,
    retries: int,
    method: str = "POST",
    verify: bool | str | Path = True,
    validate: Callable[[bytes], None] | None = None,
) -> bytes:
    if method not in {"GET", "POST"}:
        raise ValueError("unsupported public-data request method")
    if path_exists(path):
        content = path.read_bytes()
        if _official_response_problem(content, url=url):
            # A prior failed response must not short-circuit every subsequent
            # retry of the original official request. Preserve the exact bytes.
            _retain_rejected_source_response(path, content)
        else:
            try:
                if validate is not None:
                    validate(content)
            except ValueError:
                _retain_rejected_source_response(path, content)
            else:
                _record_raw_receipt_request(path, url=url, data=data, content=content, method=method)
                return content
    limiter = _global_tw_public_rate_limiter()
    headers = {
        "Accept": ("application/json" if data.get("response") == "json"
                   else "text/html,application/xhtml+xml,*/*;q=0.8"),
        "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
        "Referer": f"{MOPS_BASE}/t108sb19_q1",
        "User-Agent": "stockAgent-official-data/1.0",
        "X-Requested-With": "XMLHttpRequest",
    }
    response: requests.Response | None = None
    content: bytes | None = None
    last_error: Exception | None = None
    for attempt in range(max(0, int(retries)) + 1):
        try:
            limiter.wait()
            client = _http_session()
            try:
                response = (client.get(
                            url, params=data, headers=headers,
                            timeout=(int(timeout), int(timeout)), verify=verify,
                            **({"allow_redirects": False} if url == TWSE_ETF_DIVIDEND_ALTERNATE else {}),
                        )
                            if method == "GET" else client.post(url, data=data, headers=headers,
                                                               timeout=(int(timeout), int(timeout)), verify=verify))
            except requests.exceptions.SSLError as error:
                if not _mops_handshake_alert(url, error):
                    raise
                _discard_http_session()
                limiter.wait()
                response = _mops_system_tls_response(url, method, headers=headers, timeout=timeout,
                    params=data if method == "GET" else None, form=data if method == "POST" else None, verify=verify)
            if response.status_code in {403, 408, 429, 500, 502, 503, 504}:
                retry_after = response.headers.get("Retry-After", "").strip()
                delay = (
                    float(retry_after)
                    if retry_after.isdigit()
                    else min(60.0, 2.0**attempt)
                )
                limiter.defer(delay)
                response.close()
                if attempt < int(retries):
                    continue
            response.raise_for_status()
            if url == TWSE_ETF_DIVIDEND_ALTERNATE and response.status_code != 200:
                response.close()
                raise ValueError("unexpected status/redirect from TWSE alternate")
            candidate = response.content
            response.close()
            response = None
            problem = _official_response_problem(candidate, url=url)
            if problem:
                _retain_rejected_source_response(path, candidate)
                error_type = OfficialTemporaryResponse if problem in {"maintenance", "truncated HTML", "empty body"} else RuntimeError
                last_error = error_type(
                    f"official source returned an HTTP-200 {problem} page"
                )
                delay = min(60.0, max(5.0, 2.0**attempt))
                limiter.defer(delay)
                if attempt < int(retries):
                    time.sleep(delay)
                    continue
                raise last_error
            if validate is not None:
                try:
                    validate(candidate)
                except ValueError:
                    _retain_rejected_source_response(path, candidate)
                    raise
            content = candidate
            break
        except requests.RequestException as exc:
            last_error = exc
            if response is not None:
                response.close()
                response = None
            if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
                _discard_http_session()
            if attempt >= int(retries):
                raise
            delay = min(60.0, 2.0**attempt)
            limiter.defer(delay)
            time.sleep(delay)
    if content is None:
        raise RuntimeError(f"MOPS POST failed: {last_error}")
    if not content.strip():
        raise ValueError(f"MOPS returned an empty body for {data}")
    _write_bytes_atomic(path, content)
    _record_raw_receipt_request(path, url=url, data=data, content=content, method=method)
    return content


def parse_etf_distributions(content: bytes, *, key: BulkDividendKey) -> list[dict[str, Any]]:
    """Exact issuer amounts/pay dates from the exchange's ETF distribution view.

    Raw prices and benchmark adjustment factors never determine a cash claim.
    Future announcements may omit an amount; preserve that as unknown, not 0.
    """
    source_url = TWSE_ETF_DIVIDEND_URL if key.market == "twse" else TPEX_ETF_DIVIDEND_URL
    if key.market == "twse":
        soup = BeautifulSoup(content, "html.parser")
        table = soup.select_one("#myTable")
        if table is None or "收益分配發放日" not in table.get_text():
            raise ValueError("TWSE ETF distribution table/schema missing")
        raw_rows = []
        for tr in table.select("tbody > tr"):
            cells = [td.get_text(" ", strip=True) for td in tr.find_all("td", recursive=False)]
            if len(cells) == 1 and "無資料" in cells[0]:
                continue
            if len(cells) != 8:
                raise ValueError("TWSE ETF distribution row width changed")
            raw_rows.append(dict(zip(("stockNo", "stockName", "divDate", "inBaseDate",
                                      "inDate", "amount", "description", "year"), cells)))
    elif key.market == "tpex":
        raw_rows = json.loads(content)
        if not isinstance(raw_rows, list):
            raise ValueError("TPEx ETF distributions must be an array")
    else:
        raise ValueError(f"unsupported ETF venue: {key.market}")
    result: dict[tuple[date, str], dict[str, Any]] = {}
    for raw in raw_rows:
        if not isinstance(raw, dict) or not {"stockNo", "divDate", "inDate", "amount", "year"} <= raw.keys():
            raise ValueError("ETF distribution schema changed")
        symbol = str(raw["stockNo"]).strip().upper()
        ex_date, payment = _roc_date(str(raw["divDate"])), _roc_date(str(raw["inDate"]))
        if not SYMBOL_PATTERN.fullmatch(symbol) or ex_date is None:
            raise ValueError("ETF distribution has invalid symbol/ex-date")
        if str(raw["year"]).strip() != str(key.roc_year):
            raise ValueError("ETF distribution returned a different disclosure year")
        text = str(raw["amount"] or "").strip().replace(",", "")
        cash = None if text in {"", "-", "--"} else _number(text)
        if text not in {"", "-", "--"} and (cash is None or cash <= 0 or not re.fullmatch(r"\d+(?:\.\d+)?", text)):
            raise ValueError("ETF distribution cash amount is invalid or ambiguous")
        source_issue = None
        if payment is not None and payment < ex_date and cash is not None:
            raise ValueError("ETF distribution payment precedes ex-date")
        if payment is not None and payment < ex_date:
            # Preserve malformed preliminary announcements (e.g. TPEx 00764B
            # reports ROC 190 instead of 109) as unknown, never correct dates
            # by guessing. The raw receipt and explicit issue remain auditable.
            source_issue = "preliminary_payment_precedes_exdate"
            payment = None
        row = dict(date=ex_date, symbol=symbol, market=key.market,
                   announcement_date=None, announcement_sequence=0,
                   record_date=_roc_date(str(raw.get("inBaseDate") or "")),
                   stop_transfer_start=None, stop_transfer_end=None,
                   cash_dividend_per_share=cash, cash_payment_date=payment,
                   stock_dividend_ratio=0.0,
                   stock_dividend_value_per_share=0.0,
                   stock_par_value=None,
                   stock_delivery_date=None,
                   stock_terms_complete=True,
                   subscription_ratio=0.0, subscription_price=0.0,
                   subscription_payment_start=None, subscription_payment_end=None,
                   source_url=source_url, source_issue=source_issue,
                   source_disclosure_year=key.roc_year)
        identity = (ex_date, symbol)
        if identity in result and result[identity] != row:
            previous = result[identity]
            # Exchange pages retain both preliminary (no amount) and final
            # distribution announcements. Only a final, positive amount with
            # a valid payment date supersedes an incomplete preliminary row.
            previous_final = previous["cash_dividend_per_share"] is not None and previous["cash_payment_date"] is not None
            current_final = cash is not None and payment is not None
            if previous_final and cash is None:
                continue
            if not (current_final and previous["cash_dividend_per_share"] is None):
                raise ValueError(f"conflicting ETF distribution terms: {identity}")
        result[identity] = row
    return list(result.values())


def _collapse_etf_event_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One distribution per ex-date, including cross-disclosure-year updates.

    A priced final announcement outranks a price-less preliminary one; among
    finals use the later explicitly reported disclosure year, never file mtime
    or network completion order. Same-year conflicting finals remain an error.
    """
    result: dict[tuple[date, str], dict[str, Any]] = {}
    for row in rows:
        identity = (row["date"], row["symbol"])
        prior = result.get(identity)
        def rank(value: dict[str, Any]) -> tuple[bool, int]:
            return (value["cash_dividend_per_share"] is not None
                    and value["cash_payment_date"] is not None,
                    int(value["source_disclosure_year"]))
        if prior is None or rank(row) > rank(prior):
            result[identity] = row
        elif rank(row) == rank(prior) and row != prior:
            # Some cross-listed distributions occur in both exchange views.
            # Ignore provenance-only differences, never financial differences.
            terms = lambda value: {k: v for k, v in value.items() if k not in {"market", "source_url"}}
            if terms(row) != terms(prior):
                raise ValueError(f"conflicting cross-year ETF distribution: {identity}")
            result[identity] = min((row, prior), key=lambda value: value["source_url"])
    return [result[key] for key in sorted(result)]


def _etf_request(key: BulkDividendKey, *, alternate: bool = False) -> tuple[str, dict[str, str], str]:
    year = key.roc_year + 1911
    if key.market == "twse":
        url = TWSE_ETF_DIVIDEND_ALTERNATE if alternate else TWSE_ETF_DIVIDEND_URL
        return url, {"stkNo": "", "startDate": str(year), "endDate": str(year)}, "GET"
    if alternate:
        raise ValueError("unsupported ETF alternate market")
    return TPEX_ETF_DIVIDEND_URL, {"stkNo": "", "startDate": f"{year}0101", "endDate": f"{year}1231", "lang": "zh-tw"}, "POST"


def _parse_received_etf(content, *, key, url):
    parsed = parse_etf_distributions(content, key=key)
    return [{**row, "source_url": url} for row in parsed] if url == TWSE_ETF_DIVIDEND_ALTERNATE else parsed


def _etf_alternate_path(path):
    return f"-alternate-etf-v{ETF_PARSER_CONTRACT_VERSION}.html" in path.name


_ETF_TRANSPORT_ERRORS = (requests.ConnectionError, requests.Timeout, OfficialTemporaryResponse)


def _fetch_etf_distributions(
    raw_root: Path, key: BulkDividendKey, args: argparse.Namespace,
    *, retained: tuple[Path, int, str] | None = None, prefer_alternate: bool = False,
) -> list[dict[str, Any]]:
    year = key.roc_year + 1911
    url, data, method = _etf_request(key)
    if retained is not None:
        path, expected_size, expected_digest = retained
        try:
            url, data, method = _etf_request(key, alternate=_etf_alternate_path(path))
            content = path.read_bytes()
            if (len(content) == expected_size and _sha256_bytes(content) == expected_digest
                    and not _official_response_problem(content, url=url)):
                parsed = _parse_received_etf(content, key=key, url=url)
                # Cite the original dated observation, not a newly minted
                # receipt asserting the exchange gave us this answer today.
                _record_raw_receipt_request(path, url=url, data=data, content=content, method=method)
                return parsed
        except (OSError, ValueError):
            pass  # A suspect former response must take the ordinary live path.
    alternate_allowed = (getattr(args, "mode", None) == "daily" and key.market == "twse"
                         and year in {date.fromisoformat(args.end_date).year - 1, date.fromisoformat(args.end_date).year})
    def fetch(alternate, retries):
        url, data, method = _etf_request(key, alternate=alternate)
        tag = "-alternate" if alternate else ""
        identity = f"{key.market}-{year}-asof-{args.end_date}{tag}-etf-v{ETF_PARSER_CONTRACT_VERSION}"
        parsed = None
        anchored_keys = set()
        if alternate:
            old = _accepted_etf_receipts(raw_root, args, [key], closed_only=False).get(key)
            if old is not None:
                old_path, old_size, old_digest = old
                old_raw = old_path.read_bytes()
                if len(old_raw) != old_size or _sha256_bytes(old_raw) != old_digest:
                    raise ValueError("accepted ETF coverage anchor changed")
                target = date.fromisoformat(args.end_date)
                anchored_keys = {(row["symbol"], row["date"]) for row in parse_etf_distributions(old_raw, key=key)
                                 if row["date"] <= target and row["cash_dividend_per_share"] is not None}
        def validate(content):
            nonlocal parsed
            rows = _parse_received_etf(content, key=key, url=url)
            if alternate and not rows:
                raise ValueError("TWSE alternate returned an empty annual report")
            if anchored_keys and not anchored_keys <= {(row["symbol"], row["date"]) for row in rows
                                                        if row["cash_dividend_per_share"] is not None}:
                raise ValueError("TWSE alternate dropped previously verified cash events")
            parsed = rows
        content = _cached_or_post(_raw_path(raw_root, "etf_distributions", identity), url=url,
                                  data=data, timeout=args.timeout, retries=retries, method=method,
                                  validate=validate)
        return parsed if parsed is not None else _parse_received_etf(content, key=key, url=url)

    if not alternate_allowed:
        return fetch(False, args.retries)
    first = bool(prefer_alternate)
    # Only transient transport/maintenance triggers switching. A denial is not
    # a reason to route around provider policy. Both paths share the same limiter.
    try:
        return fetch(first, 0)
    except _ETF_TRANSPORT_ERRORS:
        return fetch(not first, 0)


def _manifest_response_rows(content: bytes, kind: str):
    """Filter canonical JSONL by its first field before decoding JSON objects."""
    token = f"/{kind}/"
    needle = token.encode("ascii")
    prefix = b'{"path":"'
    for line in content.splitlines():
        if line.startswith(prefix):
            end = line.find(b'"', len(prefix))
            if end >= 0:
                name = line[len(prefix):end]
                # Escaped or legacy layouts still use the full JSON decoder.
                if b"\\" not in name and needle not in name:
                    continue
        item = json.loads(line)
        if token in item["path"]:
            yield item


def _accepted_raw_response_manifest(raw_root: Path, args: argparse.Namespace) -> tuple[date, bytes] | None:
    if getattr(args, "mode", None) != "daily":
        return None
    target = date.fromisoformat(args.end_date)
    summary_path = args.output_dir / "tw_corporate_action_entitlements.summary.json"
    try:
        summary = json.loads(summary_path.read_bytes())
        if (summary.get("coverage_complete") is not True or summary.get("baseline_established") is not True
                or summary.get("failure_count") != 0):
            return None
        accepted_date = date.fromisoformat(summary["coverage_end"])
        if accepted_date > target:
            return None
        receipt = summary["raw_receipt_manifest"]
        manifest = (args.output_dir / receipt["relative_path"]).resolve()
        if not manifest.is_relative_to(raw_root.resolve() / "manifests"):
            return None
        content = manifest.read_bytes()
        if len(content) != receipt["size"] or _sha256_bytes(content) != receipt["sha256"] or manifest.stem != receipt["sha256"]:
            return None
        return accepted_date, content
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def _accepted_closed_etf_receipts(
    raw_root: Path, args: argparse.Namespace, keys: list[BulkDividendKey],
) -> dict[BulkDividendKey, tuple[Path, int, str]]:
    """Reuse only the proven past-year part of the last complete daily build."""
    return _accepted_etf_receipts(raw_root, args, keys, closed_only=True)


def _same_session_mops_sources(args):
    """Index exact raw slots, never import another job's coverage or parsed rows."""
    donor = getattr(args, "same_session_receipt_dir", None)
    if not donor or args.mode != "daily":
        return {}
    try:
        donor = Path(donor).resolve(strict=True)
        raw = donor / "raw" / "tw_corporate_action_entitlements"
        summary = json.loads(_read_regular_cache_bytes(
            donor / "tw_corporate_action_entitlements.summary.json", maximum=8 << 20))
        if (summary.get("coverage_end") != args.end_date or summary.get("coverage_complete") is not True
                or summary.get("baseline_established") is not True or summary.get("failure_count") != 0
                or summary.get("parser_contract_version") != PARSER_CONTRACT_VERSION):
            return {}
        ref = summary["raw_receipt_manifest"]
        digest = ref["sha256"]
        if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
            return {}
        manifest = raw / "manifests" / (digest + ".jsonl")
        if (ref["relative_path"] != manifest.relative_to(donor).as_posix()
                or manifest.resolve() != manifest):
            return {}
        content = _read_regular_cache_bytes(manifest, maximum=64 << 20)
        if len(content) != ref["size"] or _sha256_bytes(content) != digest:
            return {}
        rows = content.splitlines()
        if len(rows) != ref["entries"]:
            return {}
        suffix = f"-asof-{date.fromisoformat(args.end_date):%Y%m%d}-v{PARSER_CONTRACT_VERSION}.html"
        result = {}
        for line in rows:
            item = json.loads(line)
            rel = Path(item["path"])
            if (len(rel.parts) != 4 or rel.parts[:2] != ("raw", "tw_corporate_action_entitlements")
                    or rel.parts[2] not in {"bulk_dividends", "stock_delivery_lists", "stock_delivery_details"}
                    or not rel.name.endswith(suffix)):
                continue
            slot = (rel.parts[2], rel.name)
            if slot in result:
                return {}
            result[slot] = (donor, rel, item, digest)
        return result
    except (OSError, KeyError, TypeError, ValueError, AttributeError):
        return {}


def _verified_mops_donor(entry, url, data):
    if entry is None or url not in (MOPS_BULK_DIVIDEND_URL, MOPS_STOCK_DELIVERY_URL):
        return None
    donor, relative, item, _ = entry
    request = {"url": url, "data": data}
    canonical = json.dumps(request, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode()
    try:
        path = donor / relative
        if (item.get("request") != request or item.get("request_sha256") != _sha256_bytes(canonical)
                or path.resolve() != path):
            return None
        raw = _read_regular_cache_bytes(path, maximum=8 << 20)
        if (not raw.strip() or len(raw) != item["response_size"]
                or _sha256_bytes(raw) != item["response_sha256"] or _official_response_problem(raw, url=url)):
            return None
        return raw
    except (OSError, KeyError, TypeError, ValueError):
        return None


def _same_session_mops_or_post(path, args, *, url, data):
    """Materialize only an actually requested cache miss. Do not replace a native observation."""
    entry = getattr(args, "_same_session_sources", {}).get((path.parent.name, path.name))
    if entry is not None and not path_exists(path):
        content = _verified_mops_donor(entry, url, data)
        if content is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".verified-mops-") as temporary:
                temporary.write(content)
                temporary.flush()
                os.fsync(temporary.fileno())
                try:
                    os.link(temporary.name, path)
                except FileExistsError:
                    pass  # A native writer won; consume its result below.
                else:
                    with _RAW_RECEIPT_REQUESTS_LOCK:
                        args._same_session_used[path] = entry[3]
    # Normal response checks, request registration and business parser run even on a receipt hit.
    return _cached_or_post(path, url=url, data=data, timeout=args.timeout, retries=args.retries)


def _accepted_etf_receipts(raw_root, args, keys, *, closed_only):
    if args.mode != "daily":
        return {}
    target = date.fromisoformat(args.end_date)
    keys = {key for key in keys if not closed_only or key.roc_year + 1911 < target.year - 1}
    accepted = _accepted_raw_response_manifest(raw_root, args) if keys else None
    if accepted is None:
        return {}
    accepted_date, content = accepted
    try:
        matched: dict[BulkDividendKey, tuple[date, Path, int, str]] = {}
        for item in _manifest_response_rows(content, "etf_distributions"):
            path = args.output_dir / item["path"]
            match = re.fullmatch(r"(twse|tpex)-(\d{4})-asof-(\d{4}-\d{2}-\d{2})(-alternate)?-etf-v(\d+)\.html", path.name)
            if not match or int(match[5]) != ETF_PARSER_CONTRACT_VERSION or (match[4] and match[1] != "twse"):
                continue
            key = BulkDividendKey(match[1], int(match[2]) - 1911)
            observed_date = date.fromisoformat(match[3])
            # A snapshot captured before the disclosure year aged out of the
            # two mutable annual windows is not complete closed-year evidence.
            if (key not in keys or (closed_only and observed_date.year < int(match[2]) + 2)
                    or observed_date > accepted_date
                    or not path.resolve().is_relative_to(raw_root.resolve() / "etf_distributions")):
                continue
            url, data, method = _etf_request(key, alternate=bool(match[4]))
            request = {"url": url, "data": data}
            if method != "POST":
                request["method"] = method
            canonical = json.dumps(request, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode()
            if item["request"] != request or _sha256_bytes(canonical) != item["request_sha256"]:
                continue
            if key not in matched or observed_date > matched[key][0]:
                matched[key] = (observed_date, path, int(item["response_size"]), item["response_sha256"])
        return {key: (path, size, digest) for key, (_, path, size, digest) in matched.items()}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {}


def _recover_twse_etf_terms(raw_root, args, failed_keys, etf_rows, etf_events):
    """Retain official public raw reports only when the fresh private witness agrees."""
    root = getattr(args, "finlab_etf_corroboration_root", None)
    if root is None or args.mode != "daily" or not failed_keys:
        return [], {"status": "not_applicable"}
    target = date.fromisoformat(args.end_date)
    start = date.fromisoformat(args.start_date)
    keys = sorted(failed_keys, key=lambda key: key.roc_year)
    if any(key.market != "twse" or key.roc_year + 1911 not in {target.year - 1, target.year} for key in keys):
        return [], {"status": "unsupported_failed_scope"}
    retained = _accepted_etf_receipts(raw_root, args, keys, closed_only=False)
    if set(retained) != set(keys):
        return [], {"status": "retained_official_report_missing"}
    pending, recovered = [], []
    try:
        for key in keys:
            path, size, digest = retained[key]
            raw = path.read_bytes()
            url, data, method = _etf_request(key, alternate=_etf_alternate_path(path))
            if len(raw) != size or _sha256_bytes(raw) != digest or _official_response_problem(raw, url=url):
                return [], {"status": "retained_official_report_invalid"}
            recovered.extend(_parse_received_etf(raw, key=key, url=url))
            pending.append((path, url, data, method, raw))
        normalized = _collapse_etf_event_rows([*etf_rows, *recovered])
    except (OSError, ValueError):
        return [], {"status": "retained_official_report_invalid"}

    required_cash = {(row["date"], row["symbol"]) for row in etf_events.iter_rows(named=True)
                     if row["market"] == "twse" and row["date"].year >= target.year - 1
                     and "息" in str(row["event_type"])}
    from downloader.tw_etf_finlab_corroboration import corroborate_twse_etf_terms

    proof = corroborate_twse_etf_terms(root, target=target, start=start,
                                      exchange_rows=normalized, required_twse_cash=required_cash)
    if proof["status"] != "verified":
        return [], proof
    for path, url, data, method, raw in pending:
        _record_raw_receipt_request(path, url=url, data=data, content=raw, method=method)
    return recovered, {**proof, "recovered_market_years": [key.roc_year + 1911 for key in keys]}


def _roc_date(value: str) -> date | None:
    text = re.sub(r"\s+", "", str(value or ""))
    match = re.search(r"([0-9]{2,3})年([0-9]{1,2})月([0-9]{1,2})日", text)
    if match is None:
        match = re.search(r"([0-9]{2,3})/([0-9]{1,2})/([0-9]{1,2})", text)
    if match is None:
        return None
    try:
        return date(
            int(match.group(1)) + 1911, int(match.group(2)), int(match.group(3))
        )
    except ValueError:
        return None


def _number(value: str) -> float | None:
    text = re.sub(r"[^0-9.+-]", "", str(value or ""))
    if text in {"", "+", "-", "."}:
        return None
    try:
        result = float(text)
    except ValueError:
        return None
    return result if result == result and abs(result) != float("inf") else None


def _market_typek(market: str) -> str:
    if market == "twse":
        return "sii"
    if market == "tpex":
        return "otc"
    raise ValueError(f"unsupported company market: {market!r}")


def parse_mops_listing(content: bytes, *, key: ListingKey) -> list[DetailKey]:
    text = content.decode("utf-8", errors="strict")
    if "公司代號輸入錯誤" in text or "公司代號不可空白" in text:
        raise ValueError(f"MOPS rejected listing key {key}")
    output: list[DetailKey] = []
    seen: set[tuple[str, date, int]] = set()
    for match in DETAIL_BUTTON_PATTERN.finditer(text):
        symbol = match.group("symbol").strip().upper()
        announcement_date = date.fromisoformat(
            f"{match.group('date')[:4]}-{match.group('date')[4:6]}-{match.group('date')[6:]}"
        )
        sequence = int(match.group("seq"))
        identity = (symbol, announcement_date, sequence)
        if identity in seen:
            continue
        seen.add(identity)
        output.append(
            DetailKey(
                market=key.market,
                symbol=symbol,
                announcement_date=announcement_date,
                sequence=sequence,
            )
        )
    if output and any(item.symbol != key.symbol for item in output):
        raise ValueError(f"MOPS listing returned another symbol for {key}")
    return output


def parse_mops_stock_delivery_listing(
    content: bytes, *, key: ListingKey
) -> list[StockDeliveryDetailKey]:
    """Discover issuer stock-issue and delivery notices from MOPS t59sb09."""
    if _mops_throttle_response(content):
        raise ValueError(f"MOPS stock-delivery listing was throttled for {key}")
    soup = BeautifulSoup(content, "html.parser")
    text = " ".join(soup.get_text(" ", strip=True).split())
    if "公司代號輸入錯誤" in text or "公司代號不可空白" in text:
        raise ValueError(f"MOPS rejected stock-delivery listing key {key}")
    output: list[StockDeliveryDetailKey] = []
    seen: set[tuple[date, int]] = set()
    for control in soup.select("input[onclick]"):
        onclick = str(control.get("onclick") or "")
        date_match = re.search(r'DATE1\.value="([0-9]{8})"', onclick)
        sequence_match = re.search(r'SKEY\.value="([0-9]+)"', onclick)
        if date_match is None or sequence_match is None:
            continue
        row = control.find_parent("tr")
        subject = " ".join(
            (row.get_text(" ", strip=True) if row is not None else "").split()
        )
        if "發行新股" not in subject:
            continue
        announcement_date = date.fromisoformat(
            f"{date_match.group(1)[:4]}-{date_match.group(1)[4:6]}-"
            f"{date_match.group(1)[6:]}"
        )
        sequence = int(sequence_match.group(1))
        identity = (announcement_date, sequence)
        if identity in seen:
            continue
        seen.add(identity)
        output.append(
            StockDeliveryDetailKey(
                market=key.market,
                symbol=key.symbol,
                roc_year=key.roc_year,
                announcement_date=announcement_date,
                sequence=sequence,
                subject=subject,
            )
        )
    return output


def parse_mops_stock_delivery_detail(
    content: bytes, *, key: StockDeliveryDetailKey
) -> dict[str, Any]:
    """Parse only terms required to bind an ex-date right to delivery."""
    if _mops_throttle_response(content):
        raise ValueError(f"MOPS stock-delivery detail was throttled for {key}")
    soup = BeautifulSoup(content, "html.parser")
    text = " ".join(soup.get_text(" ", strip=True).split())
    compact = re.sub(r"\s+", "", text)
    if key.symbol not in compact[:1000]:
        raise ValueError(f"MOPS stock-delivery detail symbol differs for {key}")
    issued = re.search(r"(?:計)?發行新股([0-9,]+)股", compact)
    # Historical issuer notices occasionally put a sentence dot directly
    # between the decimal and the unit (for example ``99.2436.股``).  Keep
    # that punctuation outside the captured number instead of handing an
    # invalid trailing dot to ``float``.
    ratio = re.search(
        r"每[仟千]股(?:無償)?(?:派發|配發)"
        r"([0-9][0-9,]*(?:\.[0-9]+)?)(?:\.)?股",
        compact,
    )
    record = re.search(
        r"(?:普通股)?增資配股基準日[：:]?(?:本公司訂於)?"
        r"(?:民國)?([0-9]{2,3}年[0-9]{1,2}月[0-9]{1,2}日)",
        compact,
    )
    delivery = re.search(
        r"訂於([0-9]{2,3}年[0-9]{1,2}月[0-9]{1,2}日)"
        r"[^。]{0,80}?(?:發放|交付)[^。]{0,40}?(?:上市|上櫃)買賣",
        compact,
    )
    return {
        "key": key,
        "issue_shares": (
            None if issued is None else int(issued.group(1).replace(",", ""))
        ),
        "stock_ratio": (
            None if ratio is None else float(ratio.group(1).replace(",", "")) / 1000.0
        ),
        "record_date": _roc_date(record.group(1)) if record else None,
        "delivery_date": _roc_date(delivery.group(1)) if delivery else None,
        "source_url": MOPS_STOCK_DELIVERY_URL,
    }


def _row_value(rows: Iterable[str], label: str) -> str | None:
    for row in rows:
        compact = re.sub(r"\s+", "", row)
        index = compact.find(label)
        if index >= 0:
            return compact[index + len(label) :]
    return None


def parse_mops_detail(content: bytes, *, key: DetailKey) -> dict[str, Any]:
    soup = BeautifulSoup(content, "html.parser")
    text = soup.get_text(" ", strip=True)
    if "查無所需資料" in text:
        raise ValueError(f"MOPS detail has no data for {key}")
    rows = [
        " ".join(row.stripped_strings)
        for row in soup.select("tr")
        if row.find("tr") is None
    ]
    if key.symbol not in text[:1000]:
        raise ValueError(f"MOPS detail symbol does not match {key}")

    stop_transfer = _row_value(rows, "四、股票停止過戶起訖日期：") or ""
    stop_dates = re.findall(r"[0-9]{2,3}年[0-9]{1,2}月[0-9]{1,2}日", stop_transfer)
    record_text = _row_value(rows, "（八）權利分派基準日：")
    ex_text = _row_value(rows, "除權/除息交易日：")
    cash_payment_text = _row_value(rows, "＊現金股利發放日：")
    cash_payment_start_text = _row_value(rows, "現金增資繳款開始日：") or ""
    cash_payment_dates = re.findall(
        r"[0-9]{2,3}年[0-9]{1,2}月[0-9]{1,2}日", cash_payment_start_text
    )

    cash_row = next(
        (row for row in rows if "※除息--普通股：每壹股配發現金(股利)" in row), ""
    )
    stock_row = next(
        (row for row in rows if "※除權--普通股：每壹股配發股票(股利)" in row), ""
    )
    cash_match = re.search(r"每壹股配發現金\(股利\)\s*([0-9,.]+)\s*元", cash_row)
    stock_match = re.search(r"每壹股配發股票\(股利\)\s*([0-9,.]+)\s*元", stock_row)
    free_shares = re.findall(r"每壹仟股無償配發[^0-9]*([0-9,.]+)\s*股", stock_row)
    subscription_price = re.search(r"每股新台幣\s*([0-9,.]+)\s*元認購", stock_row)
    subscription_shares = re.search(r"元認購[^0-9]*([0-9,.]+)\s*股", stock_row)

    cash_dividend = _number(cash_match.group(1)) if cash_match else 0.0
    stock_dividend_per_share = _number(stock_match.group(1)) if stock_match else 0.0
    stock_ratio = sum(_number(value) or 0.0 for value in free_shares) / 1000.0
    # Issuers sometimes render the per-share NT$ stock dividend but leave the
    # two thousand-share components blank.  Par value is ordinarily NT$10;
    # do not infer that conversion here because exact mode must prove it.
    stock_terms_complete = not (
        (stock_dividend_per_share or 0.0) > 0.0 and not free_shares
    )
    subscription_ratio = (
        (_number(subscription_shares.group(1)) or 0.0) / 1000.0
        if subscription_shares
        else 0.0
    )
    subscription_price_value = (
        _number(subscription_price.group(1)) if subscription_price else 0.0
    )

    ex_date = _roc_date(ex_text or "")
    if ex_date is None:
        raise ValueError(f"MOPS detail lacks a valid ex-date for {key}")
    cash_payment_date = _roc_date(cash_payment_text or "")

    return {
        "date": ex_date,
        "symbol": key.symbol,
        "market": key.market,
        "announcement_date": key.announcement_date,
        "announcement_sequence": key.sequence,
        "record_date": _roc_date(record_text or ""),
        "stop_transfer_start": _roc_date(stop_dates[0]) if stop_dates else None,
        "stop_transfer_end": _roc_date(stop_dates[1]) if len(stop_dates) > 1 else None,
        "cash_dividend_per_share": float(cash_dividend),
        "cash_payment_date": cash_payment_date,
        "stock_dividend_ratio": float(stock_ratio),
        "stock_dividend_value_per_share": float(
            stock_dividend_per_share or 0.0
        ),
        "stock_par_value": None,
        "stock_delivery_date": None,
        "stock_terms_complete": bool(stock_terms_complete),
        "subscription_ratio": float(subscription_ratio),
        "subscription_price": float(subscription_price_value or 0.0),
        "subscription_payment_start": (
            _roc_date(cash_payment_dates[0]) if cash_payment_dates else None
        ),
        "subscription_payment_end": (
            _roc_date(cash_payment_dates[1]) if len(cash_payment_dates) > 1 else None
        ),
        "source_url": MOPS_DETAIL_URL,
    }


def _strict_bulk_number(value: str, *, field: str, key: BulkDividendKey) -> float:
    text = re.sub(r"\s+", "", str(value or ""))
    if text in {"", "-", "--", "不適用"}:
        return 0.0
    result = _number(text)
    if result is None:
        raise ValueError(
            f"MOPS bulk dividend has a non-numeric {field} for {key}: {value!r}"
        )
    return float(result)


def _strict_par_value(value: str, *, key: BulkDividendKey) -> float | None:
    """Parse issuer par evidence; never assume the historical NTD 10 norm."""
    text = re.sub(r"\s+", "", str(value or ""))
    if "無面額" in text:
        return None
    match = re.search(r"(?:新台幣|NT\$?)?([0-9][0-9,.]*)元", text, re.I)
    result = _number(match.group(1)) if match else None
    if result is None or result <= 0.0:
        raise ValueError(
            f"MOPS bulk dividend has an invalid par value for {key}: {value!r}"
        )
    return float(result)


def _bulk_dividend_layout(cells: list[str], *, key: BulkDividendKey) -> dict[str, int]:
    """Return the evidence-derived column map for each historical MOPS layout."""

    # MOPS changed this report twice.  The old table included employee-bonus
    # columns, the middle table removed those columns, and the current table
    # added participating shares.  Indexing by row width is deterministic
    # because each layout has a distinct width and all three retain the same
    # identifying header/report endpoint.
    layouts = {
        23: {
            "stock_earnings": 4,
            "stock_reserve": 5,
            "ex_rights_date": 6,
            "cash_earnings": 11,
            "cash_reserve": 12,
            "ex_dividend_date": 13,
            "payment_date": 14,
            "subscription_shares": 16,
            "subscription_percent": 17,
            "subscription_price": 18,
            "announcement_date": 20,
            "announcement_time": 21,
            "par_value": 22,
        },
        18: {
            "stock_earnings": 4,
            "stock_reserve": 5,
            "ex_rights_date": 6,
            "cash_earnings": 7,
            "cash_reserve": 8,
            "ex_dividend_date": 10,
            "payment_date": 11,
            "subscription_shares": 12,
            "subscription_percent": 13,
            "subscription_price": 14,
            "announcement_date": 15,
            "announcement_time": 16,
            "par_value": 17,
        },
        19: {
            "stock_earnings": 4,
            "stock_reserve": 5,
            "ex_rights_date": 6,
            "cash_earnings": 7,
            "cash_reserve": 8,
            "ex_dividend_date": 10,
            "payment_date": 11,
            "subscription_shares": 12,
            "subscription_percent": 13,
            "subscription_price": 14,
            "announcement_date": 16,
            "announcement_time": 17,
            "par_value": 18,
        },
    }
    try:
        return layouts[len(cells)]
    except KeyError as exc:
        raise ValueError(
            f"MOPS bulk dividend row width changed for {key}: {len(cells)}"
        ) from exc


def _bulk_announcement_time(
    value: str, *, key: BulkDividendKey
) -> tuple[int, int, int]:
    text = re.sub(r"\s+", "", str(value or ""))
    if not text:
        return (0, 0, 0)
    match = re.fullmatch(r"([0-9]{1,2}):([0-9]{2}):([0-9]{2})", text)
    if match is None:
        raise ValueError(
            f"MOPS bulk dividend has an invalid announcement time for {key}: {value!r}"
        )
    result = tuple(int(match.group(index)) for index in range(1, 4))
    if result[0] > 23 or result[1] > 59 or result[2] > 59:
        raise ValueError(
            f"MOPS bulk dividend has an invalid announcement time for {key}: {value!r}"
        )
    return result


def parse_mops_bulk_dividends(
    content: bytes, *, key: BulkDividendKey
) -> list[dict[str, Any]]:
    """Parse one official market-year dividend allocation table.

    ``ajax_t108sb27`` is already the normalized MOPS report: one request covers
    every issuer in a market-year and includes common cash per share, stock
    terms, ex-dates, record date, cash-payment date, and announcement time.
    A source row can generate separate cash and stock events when their ex-dates
    differ; the later reference join retains only exchange-certified keys.
    """

    if _mops_throttle_response(content):
        raise ValueError(f"MOPS bulk dividend response was throttled for {key}")
    # MOPS returns UTF-8 here without a reliable charset. Passing bytes to
    # BeautifulSoup can misidentify large TPEX tables and corrupt Chinese
    # headers. Decode strictly: malformed responses must still fail closed.
    soup = BeautifulSoup(content.decode("utf-8", errors="strict"), "html.parser")
    selected_table = None
    for table in soup.select("table"):
        header = " ".join(table.get_text(" ", strip=True).split())
        if "公司代號" in header and "現金股利發放日" in header:
            selected_table = table
            break
    if selected_table is None:
        text = " ".join(soup.get_text(" ", strip=True).split())
        if "查無資料" in text or "無資料" in text:
            return []
        raise ValueError(f"MOPS bulk dividend table is missing for {key}")

    # Corrections appear as multiple rows with the same entitlement identity
    # and progressively later announcement times.  Select the latest official
    # revision before projecting source actions into ex-date events.  A tied
    # timestamp with different terms is ambiguous and therefore fails closed.
    source_rows: dict[
        tuple[str, date | None, date | None, date | None],
        tuple[tuple[date, tuple[int, int, int]], dict[str, Any]],
    ] = {}
    for row in selected_table.select("tr"):
        cells = [
            " ".join(cell.stripped_strings).strip()
            for cell in row.find_all("td", recursive=False)
        ]
        if not cells:
            continue
        layout = _bulk_dividend_layout(cells, key=key)
        raw_symbol = cells[0].strip().upper()
        security_name = cells[1].strip()
        # The 2005-era report emitted a second pseudo-symbol row such as
        # ``8084* / 特別股*`` beside the common-share issuer row.  It is not the
        # broker-tradable common symbol represented by the exchange reference.
        if "特別股" in security_name or raw_symbol.endswith("*"):
            continue
        symbol = raw_symbol
        if SYMBOL_PATTERN.fullmatch(symbol) is None:
            raise ValueError(
                f"MOPS bulk dividend has an invalid symbol for {key}: {symbol!r}"
            )
        stock_earnings = _strict_bulk_number(
            cells[layout["stock_earnings"]],
            field="earnings stock dividend",
            key=key,
        )
        stock_reserve = _strict_bulk_number(
            cells[layout["stock_reserve"]],
            field="reserve stock dividend",
            key=key,
        )
        cash_earnings = _strict_bulk_number(
            cells[layout["cash_earnings"]],
            field="earnings cash dividend",
            key=key,
        )
        cash_reserve = _strict_bulk_number(
            cells[layout["cash_reserve"]],
            field="reserve cash dividend",
            key=key,
        )
        subscription_percent = _strict_bulk_number(
            cells[layout["subscription_percent"]],
            field="subscription percentage",
            key=key,
        )
        subscription_price = _strict_bulk_number(
            cells[layout["subscription_price"]],
            field="subscription price",
            key=key,
        )
        record_date = _roc_date(cells[3])
        ex_rights_date = _roc_date(cells[layout["ex_rights_date"]])
        ex_dividend_date = _roc_date(cells[layout["ex_dividend_date"]])
        payment_date = _roc_date(cells[layout["payment_date"]])
        announcement_date = _roc_date(cells[layout["announcement_date"]])
        announcement_time = _bulk_announcement_time(
            cells[layout["announcement_time"]], key=key
        )
        source_identity = (
            symbol,
            record_date,
            ex_rights_date,
            ex_dividend_date,
        )
        source_payload = {
            "symbol": symbol,
            "record_date": record_date,
            "ex_rights_date": ex_rights_date,
            "ex_dividend_date": ex_dividend_date,
            "payment_date": payment_date,
            "announcement_date": announcement_date,
            "stock_value_per_share": stock_earnings + stock_reserve,
            "cash_per_share": cash_earnings + cash_reserve,
            "subscription_percent": subscription_percent,
            "subscription_price": subscription_price,
            "par_value": _strict_par_value(
                cells[layout["par_value"]], key=key
            ),
        }
        revision = (announcement_date or date.min, announcement_time)
        existing = source_rows.get(source_identity)
        if existing is not None:
            existing_revision, existing_payload = existing
            if revision < existing_revision:
                continue
            if revision == existing_revision:
                if source_payload != existing_payload:
                    raise ValueError(
                        "MOPS bulk dividend has conflicting rows at the same "
                        f"revision for {key}: {source_identity}"
                    )
                continue
        source_rows[source_identity] = (revision, source_payload)

    output: list[dict[str, Any]] = []
    for _, source_payload in source_rows.values():
        symbol = source_payload["symbol"]
        record_date = source_payload["record_date"]
        ex_rights_date = source_payload["ex_rights_date"]
        ex_dividend_date = source_payload["ex_dividend_date"]
        payment_date = source_payload["payment_date"]
        announcement_date = source_payload["announcement_date"]
        stock_value_per_share = source_payload["stock_value_per_share"]
        par_value = source_payload["par_value"]
        cash_per_share = source_payload["cash_per_share"]
        subscription_percent = source_payload["subscription_percent"]
        subscription_price = source_payload["subscription_price"]
        stock_terms_complete = stock_value_per_share == 0.0 or par_value is not None
        stock_ratio = (
            0.0
            if stock_value_per_share == 0.0 or par_value is None
            else stock_value_per_share / par_value
        )
        subscription_ratio = subscription_percent / 100.0
        event_dates = {
            event_date
            for event_date in (ex_rights_date, ex_dividend_date)
            if event_date is not None
        }
        for event_date in sorted(event_dates):
            is_cash_date = event_date == ex_dividend_date
            is_stock_date = event_date == ex_rights_date
            output.append(
                {
                    "date": event_date,
                    "symbol": symbol,
                    "market": key.market,
                    "announcement_date": announcement_date,
                    "announcement_sequence": 0,
                    "record_date": record_date,
                    "stop_transfer_start": None,
                    "stop_transfer_end": None,
                    "cash_dividend_per_share": (
                        float(cash_per_share) if is_cash_date else 0.0
                    ),
                    "cash_payment_date": payment_date if is_cash_date else None,
                    "stock_dividend_ratio": (
                        float(stock_ratio) if is_stock_date else 0.0
                    ),
                    "stock_dividend_value_per_share": (
                        float(stock_value_per_share) if is_stock_date else 0.0
                    ),
                    "stock_par_value": (
                        float(par_value)
                        if is_stock_date and par_value is not None
                        else None
                    ),
                    "stock_delivery_date": None,
                    "stock_terms_complete": bool(stock_terms_complete),
                    "subscription_ratio": (
                        float(subscription_ratio) if is_stock_date else 0.0
                    ),
                    "subscription_price": (
                        float(subscription_price) if is_stock_date else 0.0
                    ),
                    "subscription_payment_start": None,
                    "subscription_payment_end": None,
                    "source_url": MOPS_BULK_DIVIDEND_URL,
                }
            )
    return output


def _read_regular_cache_bytes(path: Path, *, maximum: int) -> bytes:
    """Read a bounded owned descriptor; a FIFO/link is never a cache hit."""
    flags = os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0)
    with os.fdopen(os.open(path, flags), "rb") as handle:
        before = os.fstat(handle.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size > maximum:
            raise ValueError("parsed dividend cache is not a bounded regular file")
        content = handle.read(maximum + 1)
        after = os.fstat(handle.fileno())
    signature = lambda info: (
        info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
    )
    if (len(content) != before.st_size or len(content) > maximum
            or signature(before) != signature(after)):
        raise ValueError("parsed dividend cache changed during read")
    return content


def _bulk_parser_scope_sha256(parser: FunctionType) -> str | None:
    """Fingerprint the loaded pure parser, its transitively used helper code and globals.

    Transport, source planning and publication must not invalidate successful
    parses. Unknown/dynamic globals instead keep the conservative full-module
    identity. Interpreter and parser dependency versions are keyed separately.
    """
    namespace = parser.__globals__
    bindings: dict[str, Any] = {}
    standard = (re, date, bs4.BeautifulSoup)

    def global_names(code: CodeType):
        for operation in dis.get_instructions(code):
            if operation.opname in {"LOAD_GLOBAL", "LOAD_NAME"}:
                yield operation.argval
        for item in code.co_consts:
            if isinstance(item, CodeType):
                yield from global_names(item)

    def visit(name: str, value: Any) -> bool:
        if name in bindings:
            return True
        if name in {"__builtins__", "eval", "exec", "globals", "locals", "vars", "__import__"}:
            return False
        if isinstance(value, FunctionType) and value.__globals__ is namespace:
            # Today the pure helpers take explicit arguments. New mutable
            # closure/default state must not evade the conservative fallback.
            if value.__closure__ or value.__defaults__ or value.__kwdefaults__:
                return False
            bindings[name] = ["loaded_code", _loaded_code_identity(value.__code__)]
            return all(visit(item, namespace[item]) if item in namespace else
                       item not in {"__builtins__", "eval", "exec", "globals", "locals", "vars", "__import__"}
                       for item in set(global_names(value.__code__)))
        if isinstance(value, re.Pattern):
            if not isinstance(value.pattern, str):
                return False
            bindings[name] = ["pattern", value.pattern, value.flags]
        elif any(value is item for item in standard):
            bindings[name] = ["versioned_dependency", getattr(value, "__module__", None), value.__name__]
        elif isinstance(value, (str, bool, int)) or value is None:
            bindings[name] = ["constant", value]
        else:
            return False
        return True

    if not visit(parser.__name__, parser):
        return None
    return _sha256_bytes(json.dumps(bindings, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode())


_BULK_PARSER_SCOPE_SHA256 = _bulk_parser_scope_sha256(parse_mops_bulk_dividends)


def _bulk_parse_cache_identity(content: bytes, key: BulkDividendKey) -> dict[str, Any]:
    return {
        "cache_version": _BULK_PARSE_CACHE_VERSION,
        "response_sha256": _sha256_bytes(content),
        "response_size": len(content),
        "market": key.market,
        "roc_year": key.roc_year,
        "parser_contract_version": PARSER_CONTRACT_VERSION,
        "loaded_parser_sha256": _BULK_PARSER_SCOPE_SHA256,
        "loaded_module_sha256": _LOADED_MODULE_SHA256 if _BULK_PARSER_SCOPE_SHA256 is None else None,
        "python": sys.version,
        "beautifulsoup": bs4.__version__,
        "soupsieve": soupsieve.__version__,
        "polars": pl.__version__,
    }


def _parse_mops_bulk_dividends_cached(
    content: bytes, *, key: BulkDividendKey, cache_root: Path
) -> list[dict[str, Any]]:
    """Cache only a successful pure parse, never source or recovery acceptance.

    Callers still obtain/verify the complete raw response and official request
    receipt first. Cross-year collapse, missing-key selection, raw copying and
    stock-delivery enrichment remain outside this disposable derived cache.
    Source bytes, key, loaded code or parser dependency changes all invalidate it.
    """
    identity = _bulk_parse_cache_identity(content, key)
    digest = _sha256_bytes(json.dumps(identity, sort_keys=True).encode())
    data_path = cache_root / f"{digest}.parquet"
    receipt_path = cache_root / f"{digest}.json"
    cache_errors = (OSError, ValueError, TypeError, KeyError, pl.exceptions.PolarsError)
    try:
        receipt_bytes = _read_regular_cache_bytes(receipt_path, maximum=65536)
        receipt = json.loads(receipt_bytes)
        if not isinstance(receipt, dict) or receipt.get("identity") != identity:
            raise ValueError("parsed dividend cache identity mismatch")
        payload = _read_regular_cache_bytes(data_path, maximum=_BULK_PARSE_CACHE_MAX_BYTES)
        if (receipt.get("bytes") != len(payload)
                or receipt.get("sha256") != _sha256_bytes(payload)):
            raise ValueError("parsed dividend cache payload mismatch")
        frame = read_source_parquet(BytesIO(payload))
        schema = [[name, str(dtype)] for name, dtype in frame.schema.items()]
        if (receipt.get("rows") != frame.height or receipt.get("schema") != schema
                or receipt_bytes != _read_regular_cache_bytes(receipt_path, maximum=65536)):
            raise ValueError("parsed dividend cache changed or has an invalid schema")
        # Fresh dictionaries: later delivery enrichment must not mutate a cache.
        return frame.to_dicts()
    except cache_errors:
        pass

    # Parser failures propagate normally and must never create an empty hit.
    rows = parse_mops_bulk_dividends(content, key=key)
    try:
        frame = pl.DataFrame(rows, infer_schema_length=None, strict=True)
        # JSON also distinguishes signed zero; reject any serialization that
        # would coerce an original scalar or lose a field before publishing it.
        encode = lambda value: json.dumps(value, default=str, allow_nan=False)
        if encode(frame.to_dicts()) != encode(rows):
            return rows
        buffer = BytesIO()
        frame.write_parquet(buffer, compression="zstd", statistics=True)
        payload = buffer.getvalue()
        if len(payload) > _BULK_PARSE_CACHE_MAX_BYTES:
            return rows
        receipt = {
            "identity": identity, "bytes": len(payload),
            "sha256": _sha256_bytes(payload), "rows": frame.height,
            "schema": [[name, str(dtype)] for name, dtype in frame.schema.items()],
        }
        # Payload before receipt. Interrupted/concurrent publication is a miss;
        # rebuilding this derivative never needs another upstream request.
        atomic_write_bytes(data_path, payload)
        atomic_write_json(receipt_path, receipt, durable=False)
    except cache_errors:
        pass  # Optional cache I/O cannot turn a valid disclosure into a failure.
    return rows


def _collapse_bulk_event_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collapse cross-year revisions without hiding multiple action kinds."""

    grouped: dict[tuple[date, str], list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault((row["date"], row["symbol"]), []).append(row)

    output: list[dict[str, Any]] = []
    for event_key in sorted(grouped):
        revisions: dict[tuple[date | None, bool, bool, bool], dict[str, Any]] = {}
        for row in grouped[event_key]:
            action_identity = (
                row["record_date"],
                float(row["cash_dividend_per_share"]) > 0.0,
                float(row["stock_dividend_ratio"]) > 0.0,
                float(row["subscription_ratio"]) > 0.0,
            )
            existing = revisions.get(action_identity)
            if existing is None:
                revisions[action_identity] = row
                continue
            existing_date = existing["announcement_date"] or date.min
            candidate_date = row["announcement_date"] or date.min
            if candidate_date > existing_date:
                revisions[action_identity] = row
            elif candidate_date == existing_date and row != existing:
                raise ValueError(
                    "MOPS bulk reports conflict at the same event revision: "
                    f"{event_key}"
                )

        current = list(revisions.values())
        if len(current) == 1:
            output.append(current[0])
            continue

        # Separate issuer actions can share an exchange ex-date.  The current
        # tensor schema has one entitlement/payment slot per date and symbol,
        # so retain their combined risk markers but deliberately make the row
        # ineligible for exact-cash treatment instead of silently choosing one.
        latest = max(
            current,
            key=lambda value: value["announcement_date"] or date.min,
        )
        merged = dict(latest)
        merged["announcement_date"] = max(
            (value["announcement_date"] for value in current),
            key=lambda value: value or date.min,
        )
        record_dates = {value["record_date"] for value in current}
        merged["record_date"] = (
            next(iter(record_dates)) if len(record_dates) == 1 else None
        )
        merged["cash_dividend_per_share"] = sum(
            float(value["cash_dividend_per_share"]) for value in current
        )
        payment_dates = {
            value["cash_payment_date"]
            for value in current
            if float(value["cash_dividend_per_share"]) > 0.0
        }
        merged["cash_payment_date"] = (
            next(iter(payment_dates)) if len(payment_dates) == 1 else None
        )
        merged["stock_dividend_ratio"] = sum(
            float(value["stock_dividend_ratio"]) for value in current
        )
        merged["subscription_ratio"] = sum(
            float(value["subscription_ratio"]) for value in current
        )
        merged["stock_terms_complete"] = False
        output.append(merged)
    return output


def _verified_reference_receipt(reference_path: Path) -> dict[str, Any]:
    summary_path = reference_path.with_suffix(".summary.json")
    if not path_exists(summary_path):
        raise FileNotFoundError(summary_path)
    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(
            f"invalid corporate-action reference receipt: {summary_path}"
        ) from exc
    if not isinstance(summary, dict):
        raise ValueError("corporate-action reference receipt must be a JSON object")
    if not bool(summary.get("baseline_established")) or not bool(
        summary.get("coverage_complete")
    ):
        raise ValueError("corporate-action reference is not a complete baseline")
    if int(summary.get("failure_count", -1)) != 0:
        raise ValueError("corporate-action reference receipt contains failures")
    if int(summary.get("schema_version", -1)) < 3:
        raise ValueError("corporate-action reference schema_version must be >= 3")
    expected = summary.get("output_receipt")
    if not isinstance(expected, dict):
        raise ValueError("corporate-action reference output_receipt is missing")
    actual = _file_receipt(reference_path)
    if int(expected.get("size", -1)) != actual["size"]:
        raise ValueError("corporate-action reference size receipt mismatch")
    if str(expected.get("sha256", "")).strip().lower() != actual["sha256"]:
        raise ValueError("corporate-action reference SHA-256 receipt mismatch")
    if expected.get("source_byte_lineage") != actual.get("source_byte_lineage"):
        raise ValueError("corporate-action reference lineage receipt mismatch")
    rows = int(scan_source_parquet(reference_path).select(pl.len()).collect().item())
    if int(summary.get("rows", -1)) != rows:
        raise ValueError("corporate-action reference row receipt mismatch")
    return {
        **actual,
        "logical_path": str(reference_path),
        "summary_path": str(summary_path),
        "summary_sha256": _file_receipt(summary_path)["sha256"],
        "rows": rows,
    }


def _load_reference(
    args: argparse.Namespace,
) -> tuple[pl.DataFrame, pl.DataFrame, dict[str, Any], dict[str, Any]]:
    reference_path = args.reference or (
        args.output_dir / "tw_corporate_action_reference.parquet"
    )
    universe_path = args.universe_report or (
        args.output_dir / "stocks" / "official_symbol_build_report.csv"
    )
    if not path_exists(reference_path):
        raise FileNotFoundError(reference_path)
    if not path_exists(universe_path):
        raise FileNotFoundError(universe_path)
    reference_receipt = _verified_reference_receipt(reference_path)
    universe_receipt = _file_receipt(universe_path)
    start = date.fromisoformat(args.start_date)
    end = date.fromisoformat(args.end_date)
    if end < start:
        raise ValueError("end-date must not precede start-date")
    reference = (
        read_source_parquet(reference_path)
        .with_columns(
            pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase(),
            pl.col("market").cast(pl.String).str.to_lowercase(),
        )
        .filter(pl.col("date").is_between(start, end))
        .unique(["date", "symbol"], keep="last")
        .sort(["date", "symbol"])
    )
    universe = (
        pl.read_csv(universe_path)
        .select(
            pl.col("symbol").cast(pl.String).str.strip_chars().str.to_uppercase(),
            pl.col("security_type").cast(pl.String).str.to_lowercase(),
            pl.col("market")
            .cast(pl.String)
            .str.to_lowercase()
            .alias("universe_market"),
        )
        .unique("symbol", keep="last")
    )
    return reference, universe, reference_receipt, universe_receipt


def _mutable_receipt_suffix(*, disclosure_year: int, args: argparse.Namespace) -> str:
    """Version request-shaped receipts whose upstream result can still change."""

    end = date.fromisoformat(args.end_date)
    if args.mode == "repair" or (
        args.mode == "daily" and disclosure_year >= end.year - 1
    ):
        return f"-asof-{end:%Y%m%d}"
    return ""


def _entitlement_input_change_errors(
    reference_receipt: dict[str, Any],
    universe_receipt: dict[str, Any],
) -> list[dict[str, str]]:
    """Reject an optimistic build if either exact input changed during work.

    Canonical coordinators already serialize writers. This second fence also
    protects a standalone collector from publishing a ledger computed from an
    obsolete reference/universe after a concurrent source update.
    """

    errors: list[dict[str, str]] = []
    for label, expected in (
        ("reference", reference_receipt),
        ("universe", universe_receipt),
    ):
        try:
            # A working receipt's byte path is the sealed generation JSON,
            # while its adjacent summary belongs to the logical parquet.
            path = Path(expected.get("logical_path") or expected["path"])
            actual = (
                _verified_reference_receipt(path)
                if label == "reference"
                else _file_receipt(path)
            )
            keys = (
                ("path", "size", "sha256", "source_byte_lineage", "summary_sha256", "rows")
                if label == "reference"
                else ("size", "sha256")
            )
            if any(actual.get(key) != expected.get(key) for key in keys):
                raise ValueError(f"{label} input changed during entitlement build")
        except (OSError, KeyError, TypeError, ValueError, pl.exceptions.PolarsError) as exc:
            errors.append({
                "stage": "input_dependency_changed",
                "key": label,
                "error": f"{type(exc).__name__}: {exc}",
            })
    return errors


def _requested_listing_keys(company_events: pl.DataFrame) -> list[ListingKey]:
    keys: set[ListingKey] = set()
    for row in company_events.select("market", "symbol", "date").iter_rows(named=True):
        event_year = row["date"].year
        # Query the ex-date's disclosure year.  First-quarter actions may have
        # been announced in the preceding calendar year, so they receive one
        # additional evidence query.  A non-matching event remains on the
        # explicit avoidance path; no missing page is promoted to exact.
        disclosure_years = [event_year]
        if int(row["date"].month) <= 3:
            disclosure_years.insert(0, event_year - 1)
        for gregorian_year in disclosure_years:
            keys.add(
                ListingKey(
                    market=str(row["market"]),
                    symbol=str(row["symbol"]),
                    roc_year=gregorian_year - 1911,
                )
            )
    return sorted(keys, key=lambda value: (value.market, value.symbol, value.roc_year))


def _requested_bulk_dividend_keys(*, start: date, end: date) -> list[BulkDividendKey]:
    return [
        BulkDividendKey(market=market, roc_year=year - 1911)
        for year in range(start.year, end.year + 1)
        for market in ("twse", "tpex")
    ]


def _fetch_bulk_dividends(
    raw_root: Path,
    key: BulkDividendKey,
    args: argparse.Namespace,
) -> list[dict[str, Any]]:
    disclosure_year = key.roc_year + 1911
    identity = (
        f"{key.market}-{key.roc_year:03d}"
        f"{_mutable_receipt_suffix(disclosure_year=disclosure_year, args=args)}"
        f"-v{PARSER_CONTRACT_VERSION}"
    )
    content = _same_session_mops_or_post(
        _raw_path(raw_root, "bulk_dividends", identity), args,
        url=MOPS_BULK_DIVIDEND_URL,
        data={
            "step": "1",
            "firstin": "1",
            "TYPEK": _market_typek(key.market),
            "year": str(key.roc_year),
            "type": "2",
        },
    )
    return _parse_mops_bulk_dividends_cached(
        content, key=key,
        cache_root=raw_root.parent.parent / "state" / "parsed_corporate_actions" / "bulk_dividends",
    )


def _recover_retained_bulk_rows(
    raw_root: Path, *, output_dir: Path, missing: set[tuple[date, str]], end: date,
    target_output_dir: Path | None = None,
) -> list[dict[str, Any]]:
    """Recover disappeared historical disclosures from verified source receipts.

    A current bulk listing is not a historical tombstone. Reuse only bytes
    already bound by a content-addressed official request/response manifest;
    never infer a distribution from prices or trust an unreceipted cache file.
    Current returned rows always win, including explicitly incomplete terms.
    """
    if not missing:
        return []
    years = {year for day, _ in missing for year in (day.year - 1911, day.year - 1912)}
    end_token = end.strftime("%Y%m%d")
    known = {}
    for manifest in (raw_root / "manifests").glob("*.jsonl"):
        content = manifest.read_bytes()
        if _sha256_bytes(content) != manifest.stem:
            continue
        for item in _manifest_response_rows(content, "bulk_dividends"):
            match = re.fullmatch(
                r"(twse|tpex)-(\d+)(?:-asof-(\d{8}))?-v(?:3|4)\.html",
                Path(item["path"]).name,
            )
            if not match or (match[3] and match[3] > end_token):
                continue
            key = BulkDividendKey(match[1], int(match[2]))
            if key.roc_year not in years:
                continue
            # Several manifests can point to one request slot, especially
            # failed attempts. Never let filesystem enumeration order pick
            # which response digest is checked for the same path.
            known[(item["path"], item["response_sha256"])] = (item, key)
    with _RAW_RECEIPT_REQUESTS_LOCK:
        seen_hashes = {row["response_sha256"] for row in _RAW_RECEIPT_REQUESTS.values()}
    recovered = []
    remaining = set(missing)
    for (name, digest), (item, key) in sorted(known.items(), reverse=True):
        if not remaining:
            break
        if digest in seen_hashes:
            continue
        seen_hashes.add(digest)
        path = (output_dir / name).resolve()
        if not path.is_relative_to(raw_root.resolve()):
            raise ValueError("retained corporate-action receipt escapes source root")
        if not source_is_file(path):
            continue
        content = path.read_bytes()
        if len(content) != item["response_size"] or _sha256_bytes(content) != digest:
            # Old downloaders recorded defective HTTP-200 bodies in failed
            # attempt manifests. A successful retry replaced the request slot
            # but kept the bad bytes under their original digest. Only skip
            # that old manifest row with both the byte and rejection proofs.
            if re.fullmatch(r"[0-9a-f]{64}", digest):
                rejected = (path.parent / "rejected" / f"{digest}.response").resolve()
                if rejected.is_relative_to(raw_root.resolve()) and source_is_file(rejected):
                    previous = rejected.read_bytes()
                    if (len(previous) == item["response_size"] and _sha256_bytes(previous) == digest
                            and _official_response_problem(previous, url=MOPS_BULK_DIVIDEND_URL)):
                        continue
            raise ValueError(f"retained corporate-action receipt changed: {name}")
        request = item["request"]
        if (request.get("url") != MOPS_BULK_DIVIDEND_URL
                or request.get("data", {}).get("year") != str(key.roc_year)
                or request.get("data", {}).get("TYPEK") != _market_typek(key.market)):
            continue
        canonical = json.dumps(request, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode()
        if _sha256_bytes(canonical) != item["request_sha256"]:
            raise ValueError("retained corporate-action request hash mismatch")
        if _official_response_problem(content, url=request["url"]):
            continue
        parsed = _parse_mops_bulk_dividends_cached(
            content, key=key,
            cache_root=(target_output_dir or output_dir) / "state" / "parsed_corporate_actions" / "bulk_dividends",
        )
        selected = [row for row in _collapse_bulk_event_rows(parsed)
                    if (row["date"], row["symbol"]) in remaining]
        if selected:
            if target_output_dir is not None:
                target = target_output_dir / name
                if not target.resolve().is_relative_to(target_output_dir.resolve() / "raw"):
                    raise ValueError("retained corporate-action destination escapes raw root")
                if path_exists(target) and target.read_bytes() != content:
                    raise ValueError("retained corporate-action destination collision")
                if not path_exists(target):
                    _write_bytes_atomic(target, content)
                path = target
            _record_raw_receipt_request(path, url=request["url"], data=request["data"], content=content)
            recovered.extend(selected)
            remaining -= {(row["date"], row["symbol"]) for row in selected}
    return recovered


def _fetch_listing(
    raw_root: Path,
    key: ListingKey,
    args: argparse.Namespace,
) -> list[DetailKey]:
    disclosure_year = key.roc_year + 1911
    identity = (
        f"{key.market}-{key.symbol}-{key.roc_year:03d}"
        f"{_mutable_receipt_suffix(disclosure_year=disclosure_year, args=args)}"
        f"-v{PARSER_CONTRACT_VERSION}"
    )
    content = _cached_or_post(
        _raw_path(raw_root, "lists", identity),
        url=MOPS_LIST_URL,
        data={
            "step": "1",
            "TYPEK": _market_typek(key.market),
            "year": str(key.roc_year),
            "co_id": key.symbol,
            "month": "all",
            "b_date": "",
            "e_date": "",
            "isnew": "false",
            "firstin": "true",
        },
        timeout=args.timeout,
        retries=args.retries,
    )
    return parse_mops_listing(content, key=key)


def _fetch_listing_with_market_fallback(
    raw_root: Path,
    key: ListingKey,
    args: argparse.Namespace,
) -> list[DetailKey]:
    """Resolve historical venue changes without guessing an entitlement.

    MOPS validates the issuer code against the requested current disclosure
    market, while the exchange reference records the venue on the ex-date.
    A company that later moved between TPEx and TWSE can therefore reject the
    historically correct venue.  Query the other listed-company venue using a
    separate immutable receipt; rejection by both is a proven no-MOPS result
    and remains an ``avoid`` classification, not a transport failure.
    """

    try:
        return _fetch_listing(raw_root, key, args)
    except ValueError as primary_exc:
        if "MOPS rejected listing key" not in str(primary_exc):
            raise
    alternate = ListingKey(
        market="twse" if key.market == "tpex" else "tpex",
        symbol=key.symbol,
        roc_year=key.roc_year,
    )
    try:
        return _fetch_listing(raw_root, alternate, args)
    except ValueError as alternate_exc:
        if "MOPS rejected listing key" not in str(alternate_exc):
            raise
        return []


def _fetch_detail(
    raw_root: Path,
    key: DetailKey,
    args: argparse.Namespace,
) -> dict[str, Any]:
    identity = (
        f"{key.market}-{key.symbol}-{key.announcement_date:%Y%m%d}-"
        f"{key.sequence}"
        f"{_mutable_receipt_suffix(disclosure_year=key.announcement_date.year, args=args)}"
        f"-v{PARSER_CONTRACT_VERSION}"
    )
    content = _cached_or_post(
        _raw_path(raw_root, "details", identity),
        url=MOPS_DETAIL_URL,
        data={
            "firstin": "true",
            "TYPEK": _market_typek(key.market),
            "isnew": "false",
            "DATE1": key.announcement_date.strftime("%Y%m%d"),
            "SEQ_NO": str(key.sequence),
            "COMP": key.symbol,
            "kind": "",
            "SKIND": "G",
            "step": "2",
        },
        timeout=args.timeout,
        retries=args.retries,
    )
    return parse_mops_detail(content, key=key)


def _fetch_stock_delivery_listing(
    raw_root: Path,
    key: ListingKey,
    args: argparse.Namespace,
) -> list[StockDeliveryDetailKey]:
    content = _same_session_mops_or_post(
        _stock_delivery_list_slot(raw_root, key, args), args,
        url=MOPS_STOCK_DELIVERY_URL,
        data=_stock_delivery_list_request(key),
    )
    return parse_mops_stock_delivery_listing(content, key=key)


def _fetch_stock_delivery_listing_with_market_fallback(
    raw_root: Path,
    key: ListingKey,
    args: argparse.Namespace,
) -> list[StockDeliveryDetailKey]:
    try:
        return _fetch_stock_delivery_listing(raw_root, key, args)
    except ValueError as primary:
        if "rejected stock-delivery listing key" not in str(primary):
            raise
    alternate = ListingKey(
        market="twse" if key.market == "tpex" else "tpex",
        symbol=key.symbol,
        roc_year=key.roc_year,
    )
    try:
        return _fetch_stock_delivery_listing(raw_root, alternate, args)
    except ValueError as secondary:
        if "rejected stock-delivery listing key" not in str(secondary):
            raise
        return []


def _stock_delivery_list_request(key: ListingKey) -> dict[str, str]:
    return {"step": "1", "firstin": "1", "TYPEK": _market_typek(key.market), "co_id": key.symbol,
            "year": str(key.roc_year)}


def _stock_delivery_detail_request(key: StockDeliveryDetailKey) -> dict[str, str]:
    return {"step": "2", "firstin": "1", "TYPEK": _market_typek(key.market), "co_id": key.symbol,
            "year": str(key.roc_year), "DATE1": key.announcement_date.strftime("%Y%m%d"), "SKEY": str(key.sequence)}


def _stock_delivery_list_slot(raw_root: Path, key: ListingKey, args: argparse.Namespace) -> Path:
    asof = _mutable_receipt_suffix(disclosure_year=key.roc_year + 1911, args=args)
    return _raw_path(raw_root, "stock_delivery_lists", f"{key.market}-{key.symbol}-{key.roc_year:03d}{asof}-v{PARSER_CONTRACT_VERSION}")


def _retained_stock_delivery_detail(
    raw_root: Path, key: StockDeliveryDetailKey, args: argparse.Namespace,
    evidence: tuple[date, Mapping[Path, dict[str, Any]]],
) -> dict[str, Any] | None:
    """Recover an unchanged, already published document, not an old annual listing.

    The fresh native listing must still select this exact prior-year document,
    including its title. Published prior listing and body receipts must match.
    Keep the original observation path rather than minting a new as-of file.
    """
    accepted_day, manifest = evidence
    current_day = date.fromisoformat(args.end_date)
    if (key.announcement_date.year != current_day.year - 1 or key.announcement_date > accepted_day
            or key.roc_year != key.announcement_date.year - 1911 or accepted_day > current_day):
        return None
    list_key = ListingKey(key.market, key.symbol, key.roc_year)
    current_list = _stock_delivery_list_slot(raw_root, list_key, args)
    prior_list = _stock_delivery_list_slot(raw_root, list_key, argparse.Namespace(mode="daily", end_date=accepted_day.isoformat()))
    list_request = {"url": MOPS_STOCK_DELIVERY_URL, "data": _stock_delivery_list_request(list_key)}
    detail_request = {"url": MOPS_STOCK_DELIVERY_URL, "data": _stock_delivery_detail_request(key)}

    def verified(path: Path, item: dict[str, Any], request: dict[str, Any], *, retained: bool) -> bytes | None:
        if item.get("request") != request or not path.resolve().is_relative_to(raw_root.resolve()):
            return None
        if retained:
            request_bytes = json.dumps(request, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode()
            if item.get("request_sha256") != _sha256_bytes(request_bytes):
                return None
        raw = _read_regular_cache_bytes(path, maximum=8 << 20)
        if (len(raw) == item.get("response_size") and _sha256_bytes(raw) == item.get("response_sha256")
                and raw.strip() and not _official_response_problem(raw, url=MOPS_STOCK_DELIVERY_URL)):
            return raw
        return None

    try:
        with _RAW_RECEIPT_REQUESTS_LOCK:
            selected = _RAW_RECEIPT_REQUESTS.get(current_list)
        if selected is None or prior_list not in manifest:
            return None
        latest = verified(current_list, selected, list_request, retained=False)
        prior = verified(prior_list, manifest[prior_list], list_request, retained=True)
        if not latest or not prior or key not in parse_mops_stock_delivery_listing(latest, key=list_key) or key not in parse_mops_stock_delivery_listing(prior, key=list_key):
            return None
        prefix = f"{key.market}-{key.symbol}-{key.announcement_date:%Y%m%d}-{key.sequence}-asof-"
        for path, item in sorted(manifest.items(), reverse=True):
            if path.parent != raw_root / "stock_delivery_details" or not path.name.startswith(prefix):
                continue
            stamp = re.fullmatch(rf"(\d{{8}})-v{PARSER_CONTRACT_VERSION}\.html", path.name[len(prefix):])
            if not stamp:
                continue
            observed = date.fromisoformat(stamp[1])
            if not key.announcement_date <= observed <= accepted_day:
                continue
            content = verified(path, item, detail_request, retained=True)
            if content is None:
                continue
            row = parse_mops_stock_delivery_detail(content, key=key)
            _record_raw_receipt_request(path, url=MOPS_STOCK_DELIVERY_URL, data=detail_request["data"], content=content)
            return {**row, "retained_official_detail_as_of": observed.isoformat()}
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return None


def _accepted_stock_delivery_manifest(raw_root: Path, args: argparse.Namespace) -> tuple[date, dict[Path, dict[str, Any]]] | None:
    accepted = _accepted_raw_response_manifest(raw_root, args)
    if accepted is None:
        return None
    day, content = accepted
    try:
        return day, {args.output_dir / item["path"]: item
                    for kind in ("stock_delivery_lists", "stock_delivery_details")
                    for item in _manifest_response_rows(content, kind)}
    except (TypeError, ValueError, KeyError):
        return None


def _fetch_stock_delivery_detail(
    raw_root: Path,
    key: StockDeliveryDetailKey,
    args: argparse.Namespace,
    *, retained: tuple[date, Mapping[Path, dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    identity = (
        f"{key.market}-{key.symbol}-{key.announcement_date:%Y%m%d}-"
        f"{key.sequence}"
        f"{_mutable_receipt_suffix(disclosure_year=key.announcement_date.year, args=args)}"
        f"-v{PARSER_CONTRACT_VERSION}"
    )
    try:
        content = _same_session_mops_or_post(
            _raw_path(raw_root, "stock_delivery_details", identity), args, url=MOPS_STOCK_DELIVERY_URL,
            data=_stock_delivery_detail_request(key),
        )
    except (requests.ConnectionError, requests.Timeout):
        if retained is not None:
            recovered = _retained_stock_delivery_detail(raw_root, key, args, retained)
            if recovered is not None:
                return recovered
        raise
    return parse_mops_stock_delivery_detail(content, key=key)


def _print_stock_delivery_progress(
    stage: str,
    completed: int,
    total: int,
    failures: int,
    elapsed_seconds: float,
) -> None:
    rate = completed / elapsed_seconds if elapsed_seconds > 0 else 0.0
    remaining_seconds = (total - completed) / rate if rate > 0 else None
    eta = f"{remaining_seconds:.1f}s" if remaining_seconds is not None else "unknown"
    print(
        f"[corporate-action] stock delivery {stage} {completed}/{total} "
        f"failures={failures} elapsed={elapsed_seconds:.1f}s "
        f"rate={rate:.2f}/s eta={eta}",
        flush=True,
    )


def _prior_failure_work_order(
    args: argparse.Namespace, reference: dict[str, Any], universe: dict[str, Any],
) -> dict[str, set[str]]:
    """Only prioritize known misses for this date and exact dependency generation.

    The persisted keys are opaque equality hints. Never execute their contents,
    add a new request from them, or treat a prior failure as a coverage proof.
    """
    if args.mode != "daily":
        return {}
    path = args.output_dir / "tw_corporate_action_entitlements.attempt.summary.json"
    try:
        prior = json.loads(_read_regular_cache_bytes(path, maximum=8 << 20))
        if (prior.get("coverage_end") != args.end_date or prior.get("coverage_complete") is not False
                or prior.get("reference_receipt") != reference or prior.get("universe_receipt") != universe):
            return {}
        stages = {"bulk_dividend", "stock_delivery_listing", "stock_delivery_detail", "etf_distributions"}
        failures: dict[str, set[str]] = {}
        for row in prior.get("failures", ()):
            stage, key = row.get("stage"), row.get("key")
            if stage in stages and isinstance(key, str) and key:
                failures.setdefault(stage, set()).add(key)
                if stage == "etf_distributions" and str(row.get("error", "")).startswith(
                        ("ReadTimeout:", "ConnectTimeout:", "ConnectionError:", "SSLError:", "OfficialTemporaryResponse:")):
                    failures.setdefault("etf_transport", set()).add(key)
        return failures
    except (OSError, ValueError, TypeError, AttributeError):
        return {}


def _order_missing_first(keys: list, stage: str, prior: Mapping[str, set[str]] | None) -> list:
    missing = (prior or {}).get(stage)
    return sorted(keys, key=lambda key: repr(key) not in missing) if missing else keys


def _attach_exact_stock_delivery_dates(
    rows: list[dict[str, Any]],
    *,
    raw_root: Path,
    args: argparse.Namespace,
    workers: int,
    prior_failures: Mapping[str, set[str]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]], dict[str, int | float], bool]:
    """Bind bulk stock ratios to an independent issuer delivery disclosure."""
    candidates = [
        row
        for row in rows
        if float(row.get("stock_dividend_ratio") or 0.0) > 0.0
        and bool(row.get("stock_terms_complete"))
        and float(row.get("subscription_ratio") or 0.0) == 0.0
    ]
    for row in rows:
        row.setdefault("stock_delivery_date", None)
        row.setdefault("stock_dividend_value_per_share", 0.0)
        row.setdefault("stock_par_value", None)
    if not candidates:
        return rows, [], {
            "requested_stock_delivery_company_years": 0,
            "discovered_stock_delivery_details": 0,
            "parsed_stock_delivery_details": 0,
            "retained_verified_stock_delivery_details": 0,
            "resolved_stock_delivery_events": 0,
            "unresolved_stock_delivery_events": 0,
            "stock_delivery_listing_elapsed_seconds": 0.0,
            "stock_delivery_detail_elapsed_seconds": 0.0,
        }, False

    disclosure_end_year = datetime.now(ZoneInfo("Asia/Taipei")).year
    listing_keys = sorted(
        {
            ListingKey(
                market=str(row["market"]),
                symbol=str(row["symbol"]),
                roc_year=year - 1911,
            )
            for row in candidates
            for year in (row["date"].year, row["date"].year + 1)
            # An issuer's disclosure-year listing cannot contain a future
            # year's announcements. Historical following-year evidence stays
            # in scope; only not-yet-observable requests are excluded.
            if year <= disclosure_end_year
        },
        key=lambda value: (value.market, value.symbol, value.roc_year),
    )
    listing_limited = int(args.max_list_requests) > 0
    if listing_limited:
        listing_keys = listing_keys[: int(args.max_list_requests)]
    else:
        listing_keys = _order_missing_first(listing_keys, "stock_delivery_listing", prior_failures)
    failures: list[dict[str, str]] = []
    detail_keys: list[StockDeliveryDetailKey] = []
    listing_failures = 0
    listing_started = time.monotonic()
    print(f"[corporate-action] stock delivery listings 0/{len(listing_keys)}", flush=True)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                _fetch_stock_delivery_listing_with_market_fallback,
                raw_root,
                key,
                args,
            ): key
            for key in listing_keys
        }
        for index, future in enumerate(as_completed(futures), start=1):
            key = futures[future]
            try:
                detail_keys.extend(future.result())
            except Exception as exc:
                listing_failures += 1
                failures.append(
                    {
                        "stage": "stock_delivery_listing",
                        "key": repr(key),
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
            if index == 1 or index % 500 == 0 or index == len(futures):
                _print_stock_delivery_progress(
                    "listings", index, len(futures),
                    listing_failures,
                    time.monotonic() - listing_started,
                )
    listing_elapsed = time.monotonic() - listing_started
    detail_keys = sorted(
        set(detail_keys),
        key=lambda value: (
            value.market,
            value.symbol,
            value.announcement_date,
            value.sequence,
        ),
    )
    detail_limited = int(args.max_detail_requests) > 0
    selected_detail_keys = (
        detail_keys[: int(args.max_detail_requests)]
        if detail_limited
        else _order_missing_first(detail_keys, "stock_delivery_detail", prior_failures)
    )
    detail_rows: list[dict[str, Any]] = []
    detail_failures = 0
    retained = (_accepted_stock_delivery_manifest(raw_root, args)
                if not detail_limited and not listing_limited else None)
    detail_started = time.monotonic()
    print(f"[corporate-action] stock delivery details 0/{len(selected_detail_keys)}", flush=True)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                _fetch_stock_delivery_detail, raw_root, key, args,
                **({"retained": retained} if retained is not None else {}),
            ): key
            for key in selected_detail_keys
        }
        for index, future in enumerate(as_completed(futures), start=1):
            key = futures[future]
            try:
                detail_rows.append(future.result())
            except Exception as exc:
                detail_failures += 1
                failures.append(
                    {
                        "stage": "stock_delivery_detail",
                        "key": repr(key),
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
            if index == 1 or index % 500 == 0 or index == len(futures):
                _print_stock_delivery_progress(
                    "details", index, len(futures),
                    detail_failures,
                    time.monotonic() - detail_started,
                )
    detail_elapsed = time.monotonic() - detail_started

    by_symbol: dict[str, list[dict[str, Any]]] = {}
    for detail in detail_rows:
        key = detail["key"]
        by_symbol.setdefault(key.symbol, []).append(detail)
    resolved = 0
    for row in candidates:
        symbol_details = by_symbol.get(str(row["symbol"]), [])
        ratio = float(row["stock_dividend_ratio"])
        issues = [
            detail
            for detail in symbol_details
            if detail["record_date"] == row.get("record_date")
            and detail["stock_ratio"] is not None
            and math.isclose(
                float(detail["stock_ratio"]), ratio, rel_tol=0.0, abs_tol=1e-12
            )
            and detail["issue_shares"] is not None
        ]
        issue_sizes = {int(detail["issue_shares"]) for detail in issues}
        delivery_dates = {
            detail["delivery_date"]
            for detail in symbol_details
            if detail["delivery_date"] is not None
            and detail["delivery_date"] >= row["date"]
            and detail["issue_shares"] in issue_sizes
        }
        if len(issue_sizes) == 1 and len(delivery_dates) == 1:
            row["stock_delivery_date"] = next(iter(delivery_dates))
            resolved += 1
    return rows, failures, {
        "requested_stock_delivery_company_years": len(listing_keys),
        "discovered_stock_delivery_details": len(detail_keys),
        "parsed_stock_delivery_details": len(detail_rows),
        "retained_verified_stock_delivery_details": sum("retained_official_detail_as_of" in row for row in detail_rows),
        "resolved_stock_delivery_events": resolved,
        "unresolved_stock_delivery_events": len(candidates) - resolved,
        "stock_delivery_disclosure_through_year": disclosure_end_year,
        "stock_delivery_listing_elapsed_seconds": round(listing_elapsed, 3),
        "stock_delivery_detail_elapsed_seconds": round(detail_elapsed, 3),
    }, bool(detail_limited or listing_limited)


def _run(args: argparse.Namespace) -> None:
    args.output_dir.mkdir(parents=True, exist_ok=True)
    _reset_raw_receipt_requests()
    request_interval = _configure_tw_public_rate_limiter(args.request_interval)
    print(describe_rate_limit("tw_public", request_interval))

    reference, universe, reference_receipt, universe_receipt = _load_reference(args)
    prior_failures = _prior_failure_work_order(args, reference_receipt, universe_receipt)
    args._same_session_sources = _same_session_mops_sources(args)
    args._same_session_used = {}
    joined = reference.join(universe, on="symbol", how="left")
    company_events = joined.filter(
        pl.col("security_type").eq("stock") & pl.col("market").is_in(["twse", "tpex"])
    )
    company_cash_events = company_events.filter(
        pl.col("event_type").cast(pl.String).str.strip_chars().is_in(["息", "除息"])
    )
    noncompany_events = joined.filter(~pl.col("security_type").eq("stock"))
    raw_root = args.output_dir / "raw" / "tw_corporate_action_entitlements"

    # The normalized MOPS dividend report is natively market-year bulk data.
    # This is both more complete and orders of magnitude cheaper than issuing
    # one company-year list request followed by one detail request per event.
    # Missing stop-transfer starts remain safe because the panel applies its
    # conservative exchange-ex-date/T+2 Article 76 fallback for margin shorts.
    bulk_keys = _requested_bulk_dividend_keys(
        start=date.fromisoformat(args.start_date),
        end=date.fromisoformat(args.end_date),
    )
    limited = int(args.max_list_requests) > 0
    if limited:
        bulk_keys = bulk_keys[: int(args.max_list_requests)]
    else:
        bulk_keys = _order_missing_first(bulk_keys, "bulk_dividend", prior_failures)
    failures: list[dict[str, str]] = []
    parsed_rows: list[dict[str, Any]] = []
    workers = max(1, int(args.workers))
    with ThreadPoolExecutor(max_workers=workers) as executor:
        future_keys = {
            executor.submit(_fetch_bulk_dividends, raw_root, key, args): key
            for key in bulk_keys
        }
        for index, future in enumerate(as_completed(future_keys), start=1):
            key = future_keys[future]
            try:
                parsed_rows.extend(future.result())
            except Exception as exc:
                failures.append(
                    {
                        "stage": "bulk_dividend",
                        "key": repr(key),
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
            if index == 1 or index % 5 == 0 or index == len(bulk_keys):
                print(
                    f"[corporate-action] bulk years {index}/{len(bulk_keys)} "
                    f"events_parsed={len(parsed_rows)} failures={len(failures)}",
                    flush=True,
                )

    failures.sort(key=lambda item: (item["stage"], item["key"], item["error"]))

    parsed_rows = _collapse_bulk_event_rows(parsed_rows)
    present_keys = {(row["date"], row["symbol"]) for row in parsed_rows}
    missing_keys = {(row["date"], row["symbol"]) for row in company_cash_events.iter_rows(named=True)} - present_keys
    retained_rows = _recover_retained_bulk_rows(raw_root, output_dir=args.output_dir,
        missing=missing_keys, end=date.fromisoformat(args.end_date))
    for source in getattr(args, "retained_source_dir", []) or []:
        missing_keys -= {(row["date"], row["symbol"]) for row in retained_rows}
        retained_rows.extend(_recover_retained_bulk_rows(
            source / "raw/tw_corporate_action_entitlements", output_dir=source,
            missing=missing_keys, end=date.fromisoformat(args.end_date), target_output_dir=args.output_dir))
    parsed_rows.extend(retained_rows)
    (
        parsed_rows,
        stock_delivery_failures,
        stock_delivery_counts,
        detail_limited,
    ) = _attach_exact_stock_delivery_dates(
        parsed_rows,
        raw_root=raw_root,
        args=args,
        workers=workers,
        prior_failures=prior_failures,
    )
    failures.extend(stock_delivery_failures)
    failures.sort(key=lambda item: (item["stage"], item["key"], item["error"]))
    etf_events = joined.filter(pl.col("security_type").eq("etf"))
    etf_keys = sorted({BulkDividendKey(str(r["market"]), r["date"].year - 1911)
                       for r in etf_events.iter_rows(named=True)}, key=lambda k: (k.market, k.roc_year))
    etf_keys = _order_missing_first(etf_keys, "etf_distributions", prior_failures)
    retained_etf = _accepted_closed_etf_receipts(raw_root, args, etf_keys)
    etf_rows: list[dict[str, Any]] = []
    retryable_twse_etf: set[BulkDividendKey] = set()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(_fetch_etf_distributions, raw_root, key, args,
                                   retained=retained_etf.get(key),
                                   prefer_alternate=repr(key) in prior_failures.get("etf_transport", set())): key for key in etf_keys}
        for index, future in enumerate(as_completed(futures), start=1):
            key = futures[future]
            try:
                etf_rows.extend(future.result())
            except Exception as exc:
                failures.append({"stage": "etf_distributions", "key": repr(key),
                                 "error": f"{type(exc).__name__}: {exc}"})
                if key.market == "twse" and isinstance(exc, _ETF_TRANSPORT_ERRORS):
                    retryable_twse_etf.add(key)
            print(f"[corporate-action] ETF years {index}/{len(etf_keys)} events={len(etf_rows)} failures={len(failures)}", flush=True)
    etf_corroboration = {"status": "not_applicable"}
    if retryable_twse_etf and not limited and not detail_limited and not getattr(args, "max_detail_requests", 0):
        recovered, etf_corroboration = _recover_twse_etf_terms(raw_root, args, retryable_twse_etf, etf_rows, etf_events)
        if etf_corroboration["status"] == "verified":
            keys = {repr(key) for key in retryable_twse_etf}
            etf_corroboration["original_failures"] = [item for item in failures
                if item["stage"] == "etf_distributions" and item["key"] in keys]
            failures = [item for item in failures if item not in etf_corroboration["original_failures"]]
            etf_rows.extend(recovered)
        print(f"[corporate-action] ETF fallback {json.dumps(etf_corroboration, ensure_ascii=False)}", flush=True)
    etf_rows = _collapse_etf_event_rows(etf_rows)
    parsed_rows.extend(etf_rows)
    parsed = (
        pl.from_dicts(parsed_rows, infer_schema_length=None)
        if parsed_rows
        else pl.DataFrame()
    )
    if parsed.height:
        if parsed.select(pl.struct("date", "symbol").is_duplicated().any()).item():
            raise ValueError("corporate-action entitlement source has duplicate event keys")
        parsed = parsed.sort(
            ["date", "symbol", "announcement_date", "announcement_sequence"]
        )
    reference_keys = company_cash_events.select("date", "symbol").unique()
    matched = (
        reference_keys.join(parsed, on=["date", "symbol"], how="left")
        if parsed.height
        else reference_keys.with_columns(pl.lit(None).alias("market"))
    )
    missing = matched.filter(pl.col("market").is_null())
    output = args.output_dir / "tw_corporate_action_entitlements.parquet"
    summary_path = output.with_suffix(".summary.json")
    attempt_summary_path = output.with_suffix(".attempt.summary.json")
    complete = not limited and not detail_limited and not failures

    exact_cash = (
        parsed.filter(
            (pl.col("cash_dividend_per_share") > 0.0)
            & pl.col("cash_payment_date").is_not_null()
            & pl.col("stock_terms_complete")
            & (pl.col("stock_dividend_ratio") == 0.0)
            & (pl.col("subscription_ratio") == 0.0)
        )
        if parsed.height
        else parsed
    )
    exact_inventory = (
        parsed.filter(
            pl.col("stock_terms_complete")
            & (pl.col("stock_dividend_ratio") > 0.0)
            & pl.col("stock_delivery_date").is_not_null()
            & (pl.col("subscription_ratio") == 0.0)
            & (
                (pl.col("cash_dividend_per_share") == 0.0)
                | pl.col("cash_payment_date").is_not_null()
            )
        )
        if parsed.height
        else parsed
    )
    detail_columns = [
        "announcement_date",
        "announcement_sequence",
        "record_date",
        "stop_transfer_start",
        "stop_transfer_end",
        "cash_dividend_per_share",
        "cash_payment_date",
        "stock_dividend_ratio",
        "stock_dividend_value_per_share",
        "stock_par_value",
        "stock_delivery_date",
        "stock_terms_complete",
        "subscription_ratio",
        "subscription_price",
        "subscription_payment_start",
        "subscription_payment_end",
        "source_url",
    ]
    details_for_join = (
        parsed.select("date", "symbol", *detail_columns)
        .join(
            pl.concat(
                (
                    exact_cash.select("date", "symbol").with_columns(
                        pl.lit("exact_cash").alias("exact_handling")
                    ),
                    exact_inventory.select("date", "symbol").with_columns(
                        pl.lit("exact_inventory").alias("exact_handling")
                    ),
                ),
                how="vertical",
            ),
            on=["date", "symbol"],
            how="left",
        )
        .rename({"source_url": "mops_source_url"})
        if parsed.height
        else pl.DataFrame(
            schema={
                "date": pl.Date,
                "symbol": pl.String,
                **{
                    name: (
                        pl.Date
                        if name.endswith("_date")
                        or name.endswith("_start")
                        or name.endswith("_end")
                        or name == "announcement_date"
                        else pl.Boolean
                        if name == "stock_terms_complete"
                        else pl.Int64
                        if name == "announcement_sequence"
                        else pl.String
                        if name == "source_url"
                        else pl.Float64
                    )
                    for name in detail_columns
                },
                "exact_handling": pl.String,
            }
        ).rename({"source_url": "mops_source_url"})
    )
    ledger = (
        joined.join(details_for_join, on=["date", "symbol"], how="left")
        .with_columns(
            pl.when(pl.col("exact_handling").is_not_null())
            .then(pl.col("exact_handling"))
            .otherwise(pl.lit("avoid"))
            .alias("handling"),
            pl.when(pl.col("exact_handling").eq("exact_cash").fill_null(False))
            .then(
                pl.when(pl.col("security_type").eq("etf"))
                .then(pl.lit("exchange_etf_exact_cash"))
                .otherwise(pl.lit("mops_exact_cash"))
            )
            .when(pl.col("exact_handling").eq("exact_inventory").fill_null(False))
            .then(pl.lit("mops_exact_pending_stock"))
            .when(
                pl.col("security_type").eq("stock")
                & pl.col("event_type")
                .cast(pl.String)
                .str.strip_chars()
                .is_in(["息", "除息"])
            )
            .then(pl.lit("mops_cash_terms_unavailable_or_complex"))
            .when(pl.col("security_type").eq("stock"))
            .then(pl.lit("stock_or_subscription_action"))
            .when(pl.col("security_type").eq("etf"))
            .then(pl.lit("etf_terms_unavailable_or_noncash_action"))
            .otherwise(pl.lit("noncompany_action"))
            .alias("handling_reason"),
        )
        .drop("security_type", "universe_market", "exact_handling")
        .sort(["date", "symbol"])
    )
    ledger_exact_cash = ledger.filter(pl.col("handling").eq("exact_cash"))
    ledger_exact_inventory = ledger.filter(
        pl.col("handling").eq("exact_inventory")
    )
    if ledger.height != reference.height or ledger.select(pl.struct("date", "symbol").is_duplicated().any()).item():
        raise ValueError("corporate-action entitlement join changed reference identity/count")
    ledger_unresolved_company_cash = ledger.filter(
        pl.col("handling_reason").eq("mops_cash_terms_unavailable_or_complex")
    )

    raw_receipt_manifest = _write_content_addressed_receipt_manifest(
        output_dir=args.output_dir,
        raw_root=raw_root,
    )
    if complete:
        failures.extend(
            _entitlement_input_change_errors(reference_receipt, universe_receipt)
        )
        complete = not failures
    # An incomplete smoke/repair never replaces the established production
    # ledger.  Persist its audit summary only.
    if complete:
        _write_parquet_atomic(ledger, output)
    summary: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "parser_contract_version": PARSER_CONTRACT_VERSION,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": args.mode,
        "coverage_start": args.start_date,
        "coverage_end": args.end_date,
        "reference_rows": int(reference.height),
        "company_reference_rows": int(company_events.height),
        "company_cash_reference_rows": int(reference_keys.height),
        "noncompany_reference_rows": int(noncompany_events.height),
        "bulk_source": MOPS_BULK_DIVIDEND_URL,
        "stock_delivery_source": MOPS_STOCK_DELIVERY_URL,
        **stock_delivery_counts,
        "etf_sources": [TWSE_ETF_DIVIDEND_URL, TWSE_ETF_DIVIDEND_ALTERNATE, TPEX_ETF_DIVIDEND_URL],
        "etf_alternate_events": sum(row["source_url"] == TWSE_ETF_DIVIDEND_ALTERNATE for row in etf_rows),
        "etf_parser_contract_version": ETF_PARSER_CONTRACT_VERSION,
        "source_acquisition_contract": "session_bounded_delivery_years_and_dependency_fence_v5",
        "same_session_verified_raw_reuse": {"slots": len(args._same_session_used),
                                             "manifests": sorted(set(args._same_session_used.values()))},
        "twse_etf_corroboration": etf_corroboration,
        "prior_failed_requests_prioritized": {stage: len(keys) for stage, keys in prior_failures.items()},
        "etf_source_issues": [{"date": str(row["date"]), "symbol": row["symbol"],
                              "issue": row["source_issue"]}
                             for row in etf_rows if row.get("source_issue")],
        "requested_etf_market_years": len(etf_keys),
        "reused_verified_closed_etf_market_years": sum(
            path in _RAW_RECEIPT_REQUESTS for path, _, _ in retained_etf.values()
        ),
        "etf_reference_rows": etf_events.height,
        "exact_etf_cash_events": ledger.filter(pl.col("handling_reason") == "exchange_etf_exact_cash").height,
        "unresolved_etf_events": ledger.filter(pl.col("handling_reason") == "etf_terms_unavailable_or_noncash_action").height,
        "requested_bulk_market_years": len(bulk_keys),
        "requested_list_keys": 0,
        "discovered_details": 0,
        "parsed_details": int(parsed.height),
        "retained_official_disclosure_rows_recovered": len(retained_rows),
        "parsed_exact_cash_candidates": int(exact_cash.height),
        "parsed_exact_inventory_candidates": int(exact_inventory.height),
        "exact_cash_events": int(ledger_exact_cash.height),
        "exact_inventory_events": int(ledger_exact_inventory.height),
        "avoided_events": int(
            ledger.height
            - ledger_exact_cash.height
            - ledger_exact_inventory.height
        ),
        "cash_events_without_exact_terms": int(ledger_unresolved_company_cash.height),
        "unmatched_mops_cash_events": int(missing.height),
        "missing_examples": missing.head(50).to_dicts(),
        "failure_count": len(failures),
        "failures": failures[:200],
        "coverage_complete": bool(complete),
        "baseline_established": bool(complete and path_exists(output)),
        "rows": int(ledger.height),
        "output_receipt": _file_receipt(output) if complete else None,
        "raw_receipt_manifest": raw_receipt_manifest,
        "reference_receipt": reference_receipt,
        "universe_receipt": universe_receipt,
    }
    _write_json_atomic(summary_path if complete else attempt_summary_path, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    if not complete:
        raise SystemExit(2)


def main() -> None:
    import fcntl

    args = parse_args()
    lock_path = args.output_dir / "state" / "locks" / "tw_corporate_action_entitlements.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _run(args)


if __name__ == "__main__":
    main()
