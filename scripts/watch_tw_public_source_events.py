#!/usr/bin/env python3
"""Continuously detect and ingest version changes in every TW public dataset.

Official TWSE/TPEx/TAIFEX/TDCC/data.gov.tw feeds do not expose one common
webhook or event stream.  This daemon provides event semantics at the only
reliable boundary they share: a change in the official HTTP representation.
It uses conditional GET when the publisher exposes validators and a stable
content fingerprint otherwise.  A newly observed version is not acknowledged
until the existing downloader has parsed, validated, and receipted it.

The daemon accelerates publication pickup.  It does not replace the 08:20 and
08:30 full model-safety acceptance jobs.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import Future, ThreadPoolExecutor, wait
import csv
from dataclasses import dataclass
from datetime import datetime, time as datetime_time, timedelta
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
from typing import Any, Mapping
from urllib.parse import quote, urlencode, urlparse, urlunparse, parse_qsl
import uuid
from zoneinfo import ZoneInfo

import requests


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.common import (  # noqa: E402
    SharedRateLimiter,
    resolve_request_interval,
)
from downloader.download_tw_public_data import (  # noqa: E402
    CUSTOMS_TRADE_WIRE_CONTRACT,
    DATA_GOV_DATASET_API,
    DAILY_SUPERSEDED_DATASETS,
    DEFAULT_DATASETS,
    DatasetSpec,
    TPEX_OFFICIAL_CALENDAR_DATASET,
    TPEX_SESSION_DEPENDENT_DATASETS,
    customs_publisher_requires_verified_tls,
    validate_customs_trade_monthly,
)
from scripts.watch_tw_public_publication_group import (  # noqa: E402
    PublicationPhase,
    _changed_files,
    _download_command,
    _file_hashes,
    _latest_completed_taiex_session,
    _taiex_calendar_command,
)
from stockagent.live.service_notify import notify_systemd  # noqa: E402
from stockagent.data.tw_public_source_receipts import (  # noqa: E402
    DERIVED_INPUT_RECEIPTS,
    feature_receipt_is_archive_only,
    iter_input_receipts,
    model_feature_receipt_exclusions,
)
from stockagent.live.tw_public_source_guard import (  # noqa: E402
    TWPublicSourceUpdatePending,
    live_tw_public_source_read_guard,
)
from stockagent.live.tw_public_opening_revision import (  # noqa: E402
    active_opening_revision_freeze,
    opening_revision_gate_path,
)


TAIPEI = ZoneInfo("Asia/Taipei")
SCHEMA_VERSION = 1
VERSION_CONTRACT = "canonical_body_sha256_v3_twse_t187ap11_equivalence"
LEGACY_BODY_VERSION_CONTRACT = "canonical_body_sha256_v2"
TWT96U_CSV_URL = "https://www.twse.com.tw/SBL/TWT96U?response=open_data"
TWT96U_CSV_HEADER = (
    "集中市場證券代號", "集中市場可借券賣出股數",
    "店頭市場證券代號", "店頭市場可借券賣出股數",
)
TWT96U_JSON_FIELDS = ("TWSECode", "TWSEAvailableVolume", "GRETAICode", "GRETAIAvailableVolume")
T187AP11_CSV_FIELDS = (
    "出表日期", "資料年月", "公司代號", "公司名稱", "職稱", "姓名", "選任時持股",
    "目前持股", "設質股數", "設質股數佔持股比例", "內部人關係人目前持股合計",
    "內部人關係人設質股數", "內部人關係人設質比例",
)
# The TWSE JSON representation has one trailing ASCII space in this key; its
# CSV header does not. All row values and duplicate rows remain unchanged.
T187AP11_JSON_FIELDS = tuple(
    "選任時持股 " if field == "選任時持股" else field for field in T187AP11_CSV_FIELDS
)
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "Chrome/124.0 Safari/537.36 stockAgent-tw-public-event-monitor/1"
)
BLOCKING_DOWNLOAD_STATUSES = frozenset({"failed", "incomplete", "unsupported"})
FAST_TAGS = frozenset(
    {
        "calendar",
        "corporate_action",
        "daily",
        "day-trade",
        "disposal",
        "event",
        "flow",
        "index",
        "institutional",
        "lifecycle",
        "margin",
        "market_rule",
        "market_state",
        "material",
        "price",
        "settlement",
        "shorting",
        "universe",
    }
)
MEDIUM_TAGS = frozenset({"fundamental", "ownership", "dividend", "valuation"})
CLOSE_EVENT_DATASETS = frozenset({"twse_daily_ohlcv", "tpex_daily_ohlcv"})

# A source-version burst can make dozens of datasets pending at once (for
# example after WSL was asleep). Running every selector in one downloader
# process retains the union of their historical tables and can pin the event
# daemon at memory.high for hours while it holds the canonical refresh lock.
# Keep causal/opening inputs first, isolate the largest historical tables, and
# let the persistent monitor drain the remaining queue over subsequent cycles.
OPENING_REFRESH_PRIORITY = (
    "twse_day_trade_eligibility",
    "tpex_day_trade_eligibility",
    "twse_daily_ohlcv",
    "tpex_daily_ohlcv",
    "twse_market_index",
    "twse_daily_valuation",
    "tpex_daily_valuation",
    "twse_margin_balance",
    "tpex_margin_balance",
    "twse_institutional_trades",
    "tpex_institutional_trades",
)
MEMORY_HEAVY_REFRESH_DATASETS = frozenset(
    name
    for name in OPENING_REFRESH_PRIORITY
    if name not in {"twse_day_trade_eligibility", "tpex_day_trade_eligibility"}
)
CLOSE_EVENT_PHASE = "close_event"
CLOSE_PROBE_WINDOW_START = datetime_time(13, 25)
CLOSE_PROBE_WINDOW_END = datetime_time(14, 10)
COMPLETED_RECONCILE_COALESCE_SECONDS = 60.0
COMPLETED_RECONCILE_OVERNIGHT_END = datetime_time(4)
DEPENDENCY_SUMMARY_MAX_BYTES = 256 * 1024
# The feature summary carries verified partition history as well as source
# dependencies (about 11 MiB in production). Bound this one receipt separately
# so routine archive updates do not route through the conservative fallback.
FEATURE_DEPENDENCY_SUMMARY_MAX_BYTES = 32 * 1024 * 1024
_STOP = threading.Event()


@dataclass(frozen=True, slots=True)
class ProbeResult:
    dataset: str
    status: str
    url: str
    checked_at_taipei: str
    http_status: int | None = None
    version: str | None = None
    body_sha256: str | None = None
    etag: str | None = None
    last_modified: str | None = None
    content_length: str | None = None
    content_disposition: str | None = None
    not_modified: bool = False
    resources: dict[str, dict[str, Any]] | None = None
    error: str | None = None
    fallback_used: bool = False
    primary_error: str | None = None
    response_content_type: str | None = None
    response_bytes: int | None = None
    response_sha256: str | None = None
    error_kind: str | None = None
    failed_leg: dict[str, Any] | None = None


class SourceProbeError(RuntimeError):
    """Keep failed-response evidence separate from the last accepted version."""

    def __init__(self, message: str, *, evidence: Mapping[str, Any]) -> None:
        super().__init__(message)
        self.evidence = dict(evidence)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live-root",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public"),
    )
    parser.add_argument(
        "--state-root",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/events"),
    )
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--date-workers", type=int, default=4)
    parser.add_argument("--probe-workers", type=int, default=6)
    parser.add_argument("--timeout", type=int, default=20)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument("--heartbeat-seconds", type=float, default=30.0)
    parser.add_argument("--fast-interval-seconds", type=float, default=60.0)
    parser.add_argument("--close-probe-interval-seconds", type=float, default=5.0)
    parser.add_argument("--medium-interval-seconds", type=float, default=300.0)
    parser.add_argument("--slow-interval-seconds", type=float, default=300.0)
    parser.add_argument(
        "--max-refresh-datasets-per-cycle",
        type=int,
        default=12,
        help=(
            "maximum light datasets applied by one downloader process; "
            "memory-heavy Taiwan history datasets are always isolated"
        ),
    )
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--probe-only", action="store_true")
    parser.add_argument(
        "--no-bootstrap-refresh",
        action="store_true",
        help="establish source baselines without reconciling local parquet files",
    )
    return parser.parse_args()


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _parse_timestamp(value: object) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=TAIPEI)


def _canonical_json_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            str(key): _canonical_json_value(item)
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        }
    if isinstance(value, list):
        normalized = [_canonical_json_value(item) for item in value]
        return sorted(
            normalized,
            key=lambda item: json.dumps(
                item, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ),
        )
    return value


def _body_sha256(content: bytes, *, expected_json: bool) -> str:
    if not expected_json:
        return hashlib.sha256(content).hexdigest()
    decoded = json.loads(content)
    canonical = json.dumps(
        _canonical_json_value(decoded),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _response_body_sha256(
    content: bytes,
    *,
    expected_json: bool,
    content_type: str | None,
    content_disposition: str | None,
    source_url: str | None = None,
) -> str:
    """Fingerprint an official structured response without assuming one format.

    Several official OpenAPI endpoints negotiate either JSON or CSV at the same
    URL and may change the selected representation behind a CDN.  JSON remains
    canonicalized as before.  A response explicitly identified as CSV is parsed
    and canonicalized instead of being rejected as malformed JSON; unknown
    HTML or other 200 responses still fail closed.
    """

    if not expected_json:
        return hashlib.sha256(content).hexdigest()
    stripped = content.lstrip(b"\xef\xbb\xbf \t\r\n")
    if stripped.startswith((b"{", b"[")):
        return _body_sha256(content, expected_json=True)
    descriptor = f"{content_type or ''} {content_disposition or ''}".casefold()
    first_line = stripped.splitlines()[0] if stripped.splitlines() else b""
    csv_hint = "csv" in descriptor or (b"," in first_line and b"\n" in stripped)
    if csv_hint:
        parsed_url = urlparse(source_url or "")
        if (parsed_url.scheme == "https" and parsed_url.hostname == "openapi.twse.com.tw"
                and parsed_url.path.casefold() == "/v1/opendata/t187ap11_l"):
            return _t187ap11_csv_json_sha256(content)
        decoded: str | None = None
        for encoding in ("utf-8-sig", "cp950", "big5"):
            try:
                decoded = content.decode(encoding)
                break
            except UnicodeDecodeError:
                continue
        if decoded is None:
            raise ValueError("CSV response has no supported text encoding")
        rows = [row for row in csv.reader(decoded.splitlines()) if any(row)]
        if len(rows) < 2 or len(rows[0]) < 2:
            raise ValueError("CSV response has no header and data rows")
        width = len(rows[0])
        if any(len(row) != width for row in rows[1:]):
            raise ValueError("CSV response has inconsistent row widths")
        canonical = json.dumps(
            [rows[0], *sorted(rows[1:])],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(canonical).hexdigest()
    # Preserve fail-closed behavior for a publisher error page returned as 200.
    return _body_sha256(content, expected_json=True)


def _t187ap11_csv_json_sha256(content: bytes) -> str:
    """Fingerprint this TWSE CSV as its exact JSON record multiset.

    The same official endpoint alternates representations. Only the evidenced
    schema/key alias is normalized; every value and duplicate remains material.
    Unknown or malformed CSV is rejected, never silently acknowledged.
    """
    for encoding in ("utf-8-sig", "cp950", "big5"):
        try:
            decoded = content.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise ValueError("TWSE t187ap11 CSV has no supported text encoding")
    try:
        rows = list(csv.reader(io.StringIO(decoded, newline=""), strict=True))
    except csv.Error as exc:
        raise ValueError("invalid TWSE t187ap11 CSV") from exc
    if (len(rows) < 2 or tuple(rows[0]) != T187AP11_CSV_FIELDS
            or any(len(row) != len(T187AP11_JSON_FIELDS) for row in rows[1:])):
        raise ValueError("unexpected or empty TWSE t187ap11 CSV schema")
    records = [dict(zip(T187AP11_JSON_FIELDS, row, strict=True)) for row in rows[1:]]
    return _body_sha256(json.dumps(records, ensure_ascii=False).encode("utf-8"), expected_json=True)


def _twt96u_csv_json_sha256(content: bytes) -> str:
    """Compare TWSE's published CSV to its OpenAPI JSON, not byte formats."""
    try:
        rows = list(csv.reader(io.StringIO(content.decode("utf-8-sig"))))
    except (UnicodeDecodeError, csv.Error) as exc:
        raise ValueError("invalid TWSE TWT96U CSV") from exc
    if (len(rows) < 2 or tuple(rows[0]) != TWT96U_CSV_HEADER
            or any(len(row) != len(TWT96U_JSON_FIELDS) for row in rows[1:])):
        raise ValueError("unexpected or empty TWSE TWT96U CSV schema")
    records = [dict(zip(TWT96U_JSON_FIELDS, row)) for row in rows[1:]]
    if any(not row["TWSECode"] and not row["GRETAICode"] for row in records):
        raise ValueError("TWSE TWT96U CSV contains an empty security row")
    return _body_sha256(json.dumps(records, ensure_ascii=False).encode(), expected_json=True)


def _in_close_probe_window(observed: datetime) -> bool:
    local = observed.astimezone(TAIPEI)
    clock = local.timetz().replace(tzinfo=None)
    return bool(
        local.weekday() < 5
        and CLOSE_PROBE_WINDOW_START <= clock <= CLOSE_PROBE_WINDOW_END
    )


def _probe_interval(
    spec: DatasetSpec,
    args: argparse.Namespace,
    *,
    observed: datetime | None = None,
) -> float:
    if (
        spec.name in CLOSE_EVENT_DATASETS
        and observed is not None
        and _in_close_probe_window(observed)
    ):
        return float(getattr(args, "close_probe_interval_seconds", 5.0))
    tags = set(spec.tags)
    if spec.kind == "data_gov":
        return (
            float(args.medium_interval_seconds)
            if "daily" in tags
            else float(args.slow_interval_seconds)
        )
    if spec.kind == "historical_json_table" or tags & FAST_TAGS:
        return float(args.fast_interval_seconds)
    if tags & MEDIUM_TAGS:
        return float(args.medium_interval_seconds)
    return float(args.slow_interval_seconds)


def _probe_url(spec: DatasetSpec, observed: datetime) -> str:
    local = observed.astimezone(TAIPEI)
    if spec.kind == "data_gov":
        assert spec.data_gov_id is not None
        return DATA_GOV_DATASET_API.format(dataset_id=quote(str(spec.data_gov_id)))
    if spec.url_template:
        return spec.url_template.format(date=local.strftime(spec.date_format))
    assert spec.url is not None
    if spec.name == "tpex_delisted_company":
        parsed = urlparse(spec.url)
        query = dict(parse_qsl(parsed.query, keep_blank_values=True))
        query.update({"response": "json", "date": str(local.year), "cate": "1"})
        return urlunparse(parsed._replace(query=urlencode(query)))
    return spec.url


def _version(
    *,
    url: str,
    body_sha256: str,
    etag: str | None,
    last_modified: str | None,
    content_length: str | None,
    content_disposition: str | None,
) -> str:
    """Return the semantic representation identity.

    HTTP validators and attachment filenames are transport metadata, not data.
    Some official endpoints generate a new timestamped Content-Disposition on
    every request while returning byte-identical content.  Including those
    headers caused an endless false publication/download loop.  The caller has
    already canonicalized structured bodies, so that digest is the correct
    first-principles identity boundary.
    """

    del url, etag, last_modified, content_length, content_disposition
    return str(body_sha256)


def _migrate_version_contract(state: dict[str, Any]) -> None:
    """Migrate acknowledged versions without inventing acceptance.

    Rows whose old observed/applied versions matched were already accepted and
    can be translated atomically.  A row that was pending stays pending because
    its prior applied content digest is not available in the monitor state.
    """

    if state.get("version_contract") == VERSION_CONTRACT:
        return
    rows = state.get("datasets")
    if not isinstance(rows, Mapping):
        state["version_contract"] = VERSION_CONTRACT
        return
    if state.get("version_contract") == LEGACY_BODY_VERSION_CONTRACT:
        # v2 hashes remain evidence of what was observed/accepted, not proof
        # that a v3 CSV representation has already been downloaded. Keep both
        # hashes and pending state untouched; a fresh v3 probe and the normal
        # downloader decide whether one more update is required.
        for value in rows.values():
            if isinstance(value, dict):
                value["version_contract"] = VERSION_CONTRACT
        state["version_contract"] = VERSION_CONTRACT
        return
    for value in rows.values():
        if not isinstance(value, dict):
            continue
        old_observed = value.get("observed_version")
        old_applied = value.get("applied_version")
        acknowledged = bool(old_observed) and old_applied == old_observed
        metadata = value.get("metadata")
        resources = value.get("resources")
        new_version: str | None = None
        if isinstance(metadata, Mapping) and isinstance(resources, Mapping):
            metadata_row = dict(metadata)
            metadata_body = str(metadata_row.get("body_sha256") or "")
            resource_rows: dict[str, dict[str, Any]] = {}
            if metadata_body:
                metadata_row["version"] = metadata_body
                valid = True
                for resource_url, resource in resources.items():
                    if not isinstance(resource, Mapping):
                        valid = False
                        break
                    resource_row = dict(resource)
                    body_sha256 = str(resource_row.get("body_sha256") or "")
                    if not body_sha256:
                        valid = False
                        break
                    resource_row["version"] = body_sha256
                    resource_rows[str(resource_url)] = resource_row
                if valid:
                    value["metadata"] = metadata_row
                    value["resources"] = resource_rows
                    combined = {
                        "metadata_version": metadata_body,
                        "resources": {
                            key: resource_rows[key]["version"]
                            for key in sorted(resource_rows)
                        },
                    }
                    new_version = hashlib.sha256(
                        json.dumps(
                            combined,
                            sort_keys=True,
                            separators=(",", ":"),
                        ).encode()
                    ).hexdigest()
        else:
            body_sha256 = str(value.get("body_sha256") or "")
            if body_sha256:
                new_version = body_sha256
        if new_version:
            value["observed_version"] = new_version
            if acknowledged:
                value["applied_version"] = new_version
            value["version_contract"] = VERSION_CONTRACT
    state["version_contract"] = VERSION_CONTRACT


def _request(
    session: requests.Session,
    *,
    url: str,
    previous: Mapping[str, Any],
    expected_json: bool,
    limiter: SharedRateLimiter,
    args: argparse.Namespace,
) -> dict[str, Any]:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json,text/csv,application/xml,text/xml,*/*;q=0.8",
        "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
    }
    if previous.get("etag"):
        headers["If-None-Match"] = str(previous["etag"])
    if previous.get("last_modified"):
        headers["If-Modified-Since"] = str(previous["last_modified"])

    last_error: Exception | None = None
    evidence: dict[str, Any] = {}
    for attempt in range(int(args.retries) + 1):
        # Do not attribute a prior response to a subsequent connection timeout.
        evidence = {"error_kind": "request_error"}
        response = None
        limiter.wait()
        try:
            try:
                response = session.get(
                    url,
                    headers=headers,
                    timeout=(int(args.timeout), int(args.timeout)),
                    allow_redirects=True,
                    verify=True,
                )
            except requests.exceptions.SSLError:
                if customs_publisher_requires_verified_tls(url):
                    raise
                # A small set of official DGBAS resource hosts serves an
                # incomplete certificate chain.  Match the established
                # downloader contract: strict verification is always tried
                # first and only that concrete TLS failure permits one
                # request-local fallback.
                requests.packages.urllib3.disable_warnings()
                limiter.wait()
                response = session.get(
                    url,
                    headers=headers,
                    timeout=(int(args.timeout), int(args.timeout)),
                    allow_redirects=True,
                    verify=False,
            )
            evidence.update(
                http_status=int(response.status_code),
                response_content_type=response.headers.get("content-type"),
                response_bytes=len(response.content),
                error_kind="http_error",
            )
            if response.status_code == 304:
                prior_version = previous.get("version") or previous.get(
                    "observed_version"
                )
                if not prior_version:
                    raise RuntimeError("source returned 304 without a stored version")
                return {
                    "http_status": 304,
                    "version": str(prior_version),
                    "body_sha256": previous.get("body_sha256"),
                    "etag": response.headers.get("etag") or previous.get("etag"),
                    "last_modified": response.headers.get("last-modified")
                    or previous.get("last_modified"),
                    "content_length": previous.get("content_length"),
                    "content_disposition": response.headers.get("content-disposition")
                    or previous.get("content_disposition"),
                    "not_modified": True,
                }
            if response.status_code in {307, 403, 408, 429, 500, 502, 503, 504}:
                raise RuntimeError(f"transient HTTP {response.status_code}")
            response.raise_for_status()
            etag = response.headers.get("etag")
            last_modified = response.headers.get("last-modified")
            content_length = response.headers.get("content-length")
            content_disposition = response.headers.get("content-disposition")
            evidence["error_kind"] = "invalid_source_payload"
            body_hash = _response_body_sha256(
                response.content,
                expected_json=expected_json,
                content_type=response.headers.get("content-type"),
                content_disposition=content_disposition,
                source_url=url,
            )
            return {
                "http_status": int(response.status_code),
                "version": _version(
                    url=response.url,
                    body_sha256=body_hash,
                    etag=etag,
                    last_modified=last_modified,
                    content_length=content_length,
                    content_disposition=content_disposition,
                ),
                "body_sha256": body_hash,
                "etag": etag,
                "last_modified": last_modified,
                "content_length": content_length,
                "content_disposition": content_disposition,
                "not_modified": False,
                "content": response.content,
            }
        except (requests.RequestException, RuntimeError, ValueError, json.JSONDecodeError) as exc:
            if response is not None:
                evidence["response_sha256"] = hashlib.sha256(response.content).hexdigest()
            last_error = exc
            if attempt >= int(args.retries):
                break
            time.sleep(min(8.0, 0.5 * (2**attempt)))
    detail = str(last_error or "HTTP probe failed")
    if evidence.get("error_kind") == "invalid_source_payload":
        detail = (
            f"invalid source payload: HTTP {evidence['http_status']}; "
            f"content-type={evidence['response_content_type'] or 'unknown'}; "
            f"bytes={evidence['response_bytes']}; {detail}"
        )
    raise SourceProbeError(detail, evidence=evidence) from last_error


def _gov_probe_failure(exc, *, stage, url, metadata=None, index=None, response=None):
    # The per-resource HTTP evidence is not a metadata response, or vice versa.
    # Diagnostic URLs must never carry signed query strings or embedded userinfo.
    target = urlparse(url)
    leg = {"stage": stage, "target_host": target.hostname, "target_path": target.path,
           "resource_index": index, "all_resources_verified": False}
    if metadata is not None:
        leg.update(catalog_http_status=metadata.get("http_status"),
                   catalog_body_sha256=metadata.get("body_sha256"))
    evidence = dict(exc.evidence) if isinstance(exc, SourceProbeError) else {"error_kind": "invalid_source_payload"}
    if response is not None:
        evidence.update(http_status=response.get("http_status"), response_sha256=response.get("body_sha256"),
                        response_bytes=len(response["content"]) if isinstance(response.get("content"), bytes) else None)
    return SourceProbeError(str(exc), evidence={**evidence, "failed_leg": leg})


def _probe_data_gov(
    spec: DatasetSpec,
    *,
    observed: datetime,
    previous: Mapping[str, Any],
    limiter: SharedRateLimiter,
    args: argparse.Namespace,
) -> ProbeResult:
    url = _probe_url(spec, observed)
    session = requests.Session()
    metadata_previous = previous.get("metadata")
    metadata_previous = (
        dict(metadata_previous) if isinstance(metadata_previous, Mapping) else {}
    )
    try:
        metadata = _request(session, url=url, previous=metadata_previous, expected_json=True,
                            limiter=limiter, args=args)
    except SourceProbeError as exc:
        raise _gov_probe_failure(exc, stage="catalog", url=url) from exc
    resource_urls: list[str] = []
    if metadata.get("content") is not None:
        try:
            payload = json.loads(metadata["content"])
        except (ValueError, UnicodeError) as exc:
            raise _gov_probe_failure(exc, stage="catalog", url=url, response=metadata) from exc
        result = payload.get("result") if isinstance(payload, dict) else None
        distributions = result.get("distribution") if isinstance(result, dict) else None
        if spec.data_gov_id == "6053" and (not isinstance(result, Mapping) or str(result.get("datasetId")) != "6053"):
            raise _gov_probe_failure(ValueError("catalog identity does not match dataset 6053"),
                                     stage="catalog", url=url, response=metadata)
        if not isinstance(distributions, list):
            raise _gov_probe_failure(ValueError("data.gov.tw metadata has no distribution list"),
                                     stage="catalog", url=url, response=metadata)
        for distribution in distributions:
            if not isinstance(distribution, Mapping):
                continue
            resource = distribution.get("resourceDownloadUrl") or distribution.get(
                "resourceAPIUrl"
            )
            if resource:
                resource_urls.append(str(resource))
    else:
        saved_urls = previous.get("resource_urls")
        if isinstance(saved_urls, list):
            resource_urls = [str(item) for item in saved_urls if str(item)]
    if not resource_urls:
        raise _gov_probe_failure(ValueError("data.gov.tw dataset has no downloadable resource"),
                                 stage="catalog", url=url, response=metadata)

    prior_resources = previous.get("resources")
    prior_resources = (
        dict(prior_resources) if isinstance(prior_resources, Mapping) else {}
    )
    resources: dict[str, dict[str, Any]] = {}
    for index, resource_url in enumerate(resource_urls):
        prior = prior_resources.get(resource_url)
        prior = dict(prior) if isinstance(prior, Mapping) else {}
        physical = prior.get("wire_proof")
        if spec.data_gov_id == "6053" and (not isinstance(physical, Mapping)
                or physical.get("wire_contract") != CUSTOMS_TRADE_WIRE_CONTRACT
                or not prior.get("body_sha256") or physical.get("sha256") != prior["body_sha256"]):
            # HTTP 304 can attest identity only after the actual distribution
            # was parsed with this schema. Once requalified, no parse on 304.
            prior, physical = {}, None
        resource = None
        try:
            resource = _request(session, url=resource_url, previous=prior, expected_json=False,
                                limiter=limiter, args=args)
            if spec.data_gov_id == "6053":
                if physical is not None and physical["sha256"] == resource.get("body_sha256"):
                    resource["wire_proof"] = physical
                else:
                    body = resource.get("content")
                    if not isinstance(body, bytes) or not resource.get("body_sha256"):
                        raise ValueError("6053 distribution has no qualified current or prior body")
                    resource["wire_proof"] = {**validate_customs_trade_monthly(body), "sha256": resource["body_sha256"]}
        except (SourceProbeError, ValueError) as exc:
            raise _gov_probe_failure(exc, stage="resource", url=resource_url, metadata=metadata,
                                     index=index, response=resource) from exc
        resource.pop("content", None)
        resources[resource_url] = resource
    metadata.pop("content", None)
    combined = {
        "metadata_version": metadata["version"],
        "resources": {
            key: resources[key]["version"] for key in sorted(resources)
        },
    }
    version = hashlib.sha256(
        json.dumps(combined, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return ProbeResult(
        dataset=spec.name,
        status="ok",
        url=url,
        checked_at_taipei=observed.astimezone(TAIPEI).isoformat(timespec="seconds"),
        http_status=int(metadata["http_status"]),
        version=version,
        body_sha256=str(metadata.get("body_sha256") or ""),
        etag=metadata.get("etag"),
        last_modified=metadata.get("last_modified"),
        content_length=metadata.get("content_length"),
        content_disposition=metadata.get("content_disposition"),
        not_modified=bool(metadata.get("not_modified")) and all(
            bool(row.get("not_modified")) for row in resources.values()
        ),
        resources={"__metadata__": metadata, **resources},
    )


def _probe_one(
    spec: DatasetSpec,
    *,
    observed: datetime,
    previous: Mapping[str, Any],
    limiter: SharedRateLimiter,
    args: argparse.Namespace,
) -> ProbeResult:
    url = _probe_url(spec, observed)
    try:
        if spec.kind == "data_gov":
            return _probe_data_gov(
                spec,
                observed=observed,
                previous=previous,
                limiter=limiter,
                args=args,
            )
        session = requests.Session()
        fetched = _request(
            session,
            url=url,
            previous=previous,
            expected_json=True,
            limiter=limiter,
            args=args,
        )
        fetched.pop("content", None)
        return ProbeResult(
            dataset=spec.name,
            status="ok",
            url=url,
            checked_at_taipei=observed.astimezone(TAIPEI).isoformat(
                timespec="seconds"
            ),
            **fetched,
        )
    except Exception as exc:
        if spec.name == "twse_api_sbl_twt96u":
            # The government data catalog links this TWSE CSV representation of
            # the same dataset. Do not reuse JSON endpoint HTTP validators on a
            # different host, and never acknowledge a changed version here:
            # the existing downloader/receipt path still owns publication.
            try:
                fetched = _request(
                    requests.Session(), url=TWT96U_CSV_URL, previous={},
                    expected_json=True, limiter=limiter, args=args,
                )
                digest = _twt96u_csv_json_sha256(fetched.pop("content"))
                fetched.update(version=digest, body_sha256=digest,
                               etag=None, last_modified=None, not_modified=False)
                return ProbeResult(
                    dataset=spec.name, status="ok", url=TWT96U_CSV_URL,
                    checked_at_taipei=observed.astimezone(TAIPEI).isoformat(timespec="seconds"),
                    fallback_used=True, primary_error=str(exc), **fetched,
                )
            except Exception as fallback_exc:
                return ProbeResult(
                    dataset=spec.name, status="failed", url=url,
                    checked_at_taipei=observed.astimezone(TAIPEI).isoformat(timespec="seconds"),
                    error=f"primary: {exc}; official CSV fallback: {fallback_exc}",
                    primary_error=str(exc),
                )
        return ProbeResult(
            dataset=spec.name,
            status="failed",
            url=url,
            checked_at_taipei=observed.astimezone(TAIPEI).isoformat(
                timespec="seconds"
            ),
            error=str(exc),
            **(exc.evidence if isinstance(exc, SourceProbeError) else {}),
        )


def _probe_specs(
    specs: list[DatasetSpec],
    *,
    observed: datetime,
    rows: Mapping[str, Any],
    limiter: SharedRateLimiter,
    args: argparse.Namespace,
) -> list[ProbeResult]:
    # Host grouping is observable in receipts and bounds concurrent connection
    # pools, while the process-shared limiter remains the authoritative 10 rps
    # ceiling across this daemon and downloader subprocesses.
    groups: dict[str, list[DatasetSpec]] = defaultdict(list)
    for spec in specs:
        groups[urlparse(_probe_url(spec, observed)).netloc].append(spec)
    for group in groups.values():
        group.sort(
            key=lambda spec: (
                spec.name not in CLOSE_EVENT_DATASETS,
                spec.name,
            )
        )

    def run_group(group: list[DatasetSpec]) -> list[ProbeResult]:
        output: list[ProbeResult] = []
        for spec in group:
            previous = rows.get(spec.name)
            previous = dict(previous) if isinstance(previous, Mapping) else {}
            output.append(
                _probe_one(
                    spec,
                    observed=datetime.now(TAIPEI),
                    previous=previous,
                    limiter=limiter,
                    args=args,
                )
            )
        return output

    results: list[ProbeResult] = []
    with ThreadPoolExecutor(
        max_workers=min(int(args.probe_workers), max(1, len(groups)))
    ) as executor:
        pending = {
            executor.submit(run_group, group) for group in groups.values()
        }
        completed_count = 0
        while pending:
            done, pending = wait(
                pending,
                timeout=max(1.0, min(10.0, float(args.heartbeat_seconds) / 2.0)),
            )
            for future in done:
                group_results = future.result()
                completed_count += len(group_results)
                results.extend(group_results)
            notify_systemd(
                "WATCHDOG=1\n"
                f"STATUS=probing TW public sources completed={completed_count}/"
                f"{len(specs)} pending_hosts={len(pending)}"
            )
    return sorted(results, key=lambda row: row.dataset)


def _registry(specs: list[DatasetSpec], args: argparse.Namespace) -> tuple[str, list[dict[str, Any]]]:
    rows = [
        {
            "dataset": spec.name,
            "kind": spec.kind,
            "source": spec.source,
            "tags": list(spec.tags),
            "probe_template": spec.url
            or spec.url_template
            or DATA_GOV_DATASET_API.format(dataset_id=spec.data_gov_id),
            "interval_seconds": _probe_interval(spec, args),
            "close_probe_interval_seconds": (
                float(getattr(args, "close_probe_interval_seconds", 5.0))
                if spec.name in CLOSE_EVENT_DATASETS
                else None
            ),
        }
        for spec in specs
    ]
    digest = hashlib.sha256(
        json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return digest, rows


def _new_state(specs: list[DatasetSpec], args: argparse.Namespace) -> dict[str, Any]:
    registry_sha256, registry = _registry(specs, args)
    return {
        "schema_version": SCHEMA_VERSION,
        "version_contract": VERSION_CONTRACT,
        "status": "warming",
        "registry_sha256": registry_sha256,
        "registered_dataset_count": len(specs),
        "monitored_dataset_count": len(specs),
        "registry": registry,
        "datasets": {},
        "started_at_taipei": datetime.now(TAIPEI).isoformat(timespec="seconds"),
    }


def _load_state(path: Path, specs: list[DatasetSpec], args: argparse.Namespace) -> dict[str, Any]:
    expected_sha, registry = _registry(specs, args)
    state = _read_json(path)
    if state.get("schema_version") != SCHEMA_VERSION:
        return _new_state(specs, args)
    prior_sha = state.get("registry_sha256")
    registry_changed = prior_sha != expected_sha
    prior_registry = state.get("registry")
    existing: set[str] | None = None
    if registry_changed and isinstance(prior_registry, list) and prior_registry:
        # Pure admission of new endpoints does not invalidate an unchanged
        # endpoint's successful observation, acknowledgement or next probe.
        # Do not preserve a cadence based on a corrupt or changed registry.
        if hashlib.sha256(json.dumps(prior_registry, sort_keys=True, separators=(",", ":")).encode()).hexdigest() == prior_sha:
            new_by_name = {row["dataset"]: row for row in registry}
            if all(isinstance(row, dict) and type(row.get("dataset")) is str
                   and new_by_name.get(row["dataset"]) == row for row in prior_registry):
                names = {row["dataset"] for row in prior_registry}
                if len(names)==len(prior_registry) and len(new_by_name)==len(registry) and names<new_by_name.keys():
                    existing = names
    prior_rows = state.get("datasets")
    prior_rows = dict(prior_rows) if isinstance(prior_rows, Mapping) else {}
    state["registry_sha256"] = expected_sha
    state["registry"] = registry
    state["registered_dataset_count"] = len(specs)
    state["monitored_dataset_count"] = len(specs)
    state["datasets"] = {
        spec.name: dict(prior_rows.get(spec.name, {}))
        for spec in specs
        if isinstance(prior_rows.get(spec.name, {}), Mapping)
    }
    _migrate_version_contract(state)
    if registry_changed:
        for name, row in state["datasets"].items():
            if existing is None:
                row.pop("next_probe_at_taipei", None)
            elif name not in existing:
                # A row outside the previous accepted registry cannot qualify
                # a newly added source. The normal original owner must probe it.
                state["datasets"][name] = {}
    return state


def _apply_probe_results(
    state: dict[str, Any],
    results: list[ProbeResult],
    *,
    specs_by_name: Mapping[str, DatasetSpec],
    args: argparse.Namespace,
) -> list[str]:
    rows = state.setdefault("datasets", {})
    changed: list[str] = []
    for result in results:
        row = rows.setdefault(result.dataset, {})
        prior_version = row.get("observed_version")
        checked = _parse_timestamp(result.checked_at_taipei) or datetime.now(TAIPEI)
        interval = _probe_interval(
            specs_by_name[result.dataset],
            args,
            observed=checked,
        )
        row.update(
            {
                "dataset": result.dataset,
                "kind": specs_by_name[result.dataset].kind,
                "source": specs_by_name[result.dataset].source,
                "tags": list(specs_by_name[result.dataset].tags),
                "probe_url": result.url,
                "interval_seconds": interval,
                "last_checked_at_taipei": result.checked_at_taipei,
                "last_probe_status": result.status,
                "primary_probe_status": "failed" if result.primary_error else result.status,
                "primary_probe_error": result.primary_error,
                "official_fallback_used": result.fallback_used,
                # Existing http_status/body_sha256 describe the last accepted
                # representation. Never replace its fingerprint with an HTML
                # error page, or display its old 304 as this failed response.
                "last_probe_http_status": result.http_status,
                "last_probe_response_content_type": result.response_content_type,
                "last_probe_response_bytes": result.response_bytes,
                "last_probe_response_sha256": result.response_sha256,
                "last_probe_error_kind": result.error_kind,
                "last_probe_failed_leg": result.failed_leg,
            }
        )
        if result.status == "ok" and result.version:
            for key in (
                "http_status",
                "body_sha256",
                "etag",
                "last_modified",
                "content_length",
                "content_disposition",
                "not_modified",
            ):
                row[key] = getattr(result, key)
            if result.resources is not None:
                metadata = result.resources.get("__metadata__", {})
                row["metadata"] = metadata
                row["resources"] = {
                    key: value
                    for key, value in result.resources.items()
                    if key != "__metadata__"
                }
                row["resource_urls"] = sorted(row["resources"])
            row["observed_version"] = result.version
            row["last_error"] = None
            row["consecutive_probe_failures"] = 0
            row["next_probe_at_taipei"] = (
                checked + timedelta(seconds=interval)
            ).isoformat(timespec="seconds")
            if prior_version is not None and prior_version != result.version:
                row["last_changed_at_taipei"] = result.checked_at_taipei
                row["change_count"] = int(row.get("change_count") or 0) + 1
                changed.append(result.dataset)
            if row.get("applied_version") != result.version:
                row.setdefault("pending_since_taipei", result.checked_at_taipei)
        else:
            failures = int(row.get("consecutive_probe_failures") or 0) + 1
            row["consecutive_probe_failures"] = failures
            row["last_error"] = result.error
            backoff = min(
                interval,
                30.0 * (2 ** min(failures - 1, 4)),
            )
            row["next_probe_at_taipei"] = (
                checked + timedelta(seconds=max(5.0, backoff))
            ).isoformat(timespec="seconds")
    return changed


def _download_report(metadata_dir: Path) -> dict[str, dict[str, str]]:
    path = metadata_dir / "download_report.csv"
    output: dict[str, dict[str, str]] = {}
    try:
        with path.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                if row.get("dataset"):
                    output[str(row["dataset"])] = dict(row)
    except (OSError, UnicodeError, csv.Error):
        return {}
    return output


def _resilient_download_args(args: argparse.Namespace) -> argparse.Namespace:
    """Keep fast probes while giving an observed change time to download."""

    resolved = argparse.Namespace(**vars(args))
    resolved.timeout = max(60, int(getattr(args, "timeout", 20)))
    resolved.retries = max(4, int(getattr(args, "retries", 2)))
    return resolved


def _completed_calendar_is_current(live_root: Path, observed: datetime) -> bool:
    """Avoid re-downloading a receipt-verified calendar on every close event."""

    try:
        return _latest_completed_taiex_session(
            live_root,
            observed=observed,
        ) == observed.astimezone(TAIPEI).date().isoformat()
    except Exception:
        return False


def _refresh_selector_names(names: list[str]) -> list[str]:
    """Include the TPEx calendar baseline before any dependent refresh."""

    selected = set(names)
    if selected & TPEX_SESSION_DEPENDENT_DATASETS:
        selected.add(TPEX_OFFICIAL_CALENDAR_DATASET)
    return sorted(selected)


def _calendar_advance_refresh_names(
    names: list[str],
    *,
    live_root: Path,
    specs_by_name: Mapping[str, DatasetSpec],
    observed: datetime,
) -> tuple[list[str], bool]:
    """Make a newly published session immediately pull both close cores.

    The TAIEX session archive is the authority for which dates must exist.  If
    it advances after an unrelated historical-source event, downloading only
    that triggering dataset leaves TWSE/TPEx OHLCV falsely "up to date" until
    the next fixed sweep.  Expand the same atomic refresh before the calendar
    command runs so the close event can be accepted in that cycle.
    """

    selected = sorted(set(names))
    historical = any(
        specs_by_name[name].kind == "historical_json_table"
        for name in selected
    )
    local = observed.astimezone(TAIPEI)
    needs_calendar = bool(
        historical
        and local.timetz().replace(tzinfo=None) >= datetime_time(13, 30)
        and not _completed_calendar_is_current(live_root, local)
    )
    if needs_calendar:
        selected = sorted(set(selected) | set(CLOSE_EVENT_DATASETS))
    return selected, needs_calendar


def _download_retry_due(row: Mapping[str, Any], observed: datetime) -> bool:
    retry_at = _parse_timestamp(row.get("next_download_retry_at_taipei"))
    return retry_at is None or retry_at <= observed


def _bounded_refresh_names(names: list[str], *, maximum: int) -> list[str]:
    """Choose one bounded, deterministic source-event refresh batch.

    Heavy canonical Parquet histories are deliberately run alone because the
    downloader's peak working set is driven by the selected tables, not by the
    number of HTTP requests. Successful names leave the pending set; failed
    names receive retry backoff, so this ordering cannot starve later names.
    """

    if maximum <= 0:
        raise ValueError("max refresh datasets per cycle must be positive")
    priority = {name: index for index, name in enumerate(OPENING_REFRESH_PRIORITY)}
    ordered = sorted(
        set(names),
        key=lambda name: (priority.get(name, len(priority)), name),
    )
    if not ordered:
        return []
    if ordered[0] in MEMORY_HEAVY_REFRESH_DATASETS:
        return ordered[:1]
    light: list[str] = []
    for name in ordered:
        if name in MEMORY_HEAVY_REFRESH_DATASETS:
            break
        light.append(name)
        if len(light) >= maximum:
            break
    return light or ordered[:1]


def _deferred_opening_refresh(
    names: list[str],
    *,
    state_root: Path,
    freeze: Mapping[str, Any],
) -> dict[str, Any]:
    observed = datetime.now(TAIPEI)
    run_id = observed.strftime("%Y%m%dT%H%M%S%f")
    payload = {
        "schema_version": SCHEMA_VERSION,
        "event_id": run_id,
        "status": "deferred_opening_revision",
        "event_kind": "version_change",
        "started_at_taipei": observed.isoformat(timespec="seconds"),
        "completed_at_taipei": observed.isoformat(timespec="seconds"),
        "triggered_dataset_count": len(names),
        "triggered_datasets": sorted(names),
        "accepted_dataset_count": 0,
        "accepted_datasets": [],
        "failed_dataset_count": 0,
        "failed_datasets": [],
        "deferred_apply_until_taipei": freeze.get(
            "defer_apply_until_taipei"
        ),
        "opening_revision_frozen_at_taipei": freeze.get("frozen_at_taipei"),
        "message": "official versions observed; canonical apply deferred by opening revision lease",
    }
    _atomic_json(state_root / "events" / "latest.json", payload)
    _atomic_json(state_root / "events" / "runs" / f"{run_id}.json", payload)
    return payload


def _deferred_source_lease(names, scope):
    now = datetime.now(TAIPEI)
    return {
        "status": "waiting_source_lease", "lease": scope, "datasets": list(names),
        "accepted_datasets": [], "provider_calls": 0,
        "observed_at_taipei": now.isoformat(timespec="seconds"),
        "next_retry_at_taipei": (now + timedelta(seconds=5)).isoformat(timespec="seconds"),
    }


def _refresh_pending(
    names: list[str],
    *,
    state: dict[str, Any],
    live_root: Path,
    state_root: Path,
    specs_by_name: Mapping[str, DatasetSpec],
    args: argparse.Namespace,
) -> dict[str, Any]:
    # Do not turn a physical volume rejection into an exclusive market lock.
    # Keep publishing source events, including every observed/unapplied
    # version. The existing retry clock wakes the same pending apply.
    from stockagent.data.working_parquet import admit_registered_source
    capacity = admit_registered_source(live_root, 0, wait_for_sample=bool(getattr(args, "once", True)))
    if capacity.get("state") not in {"admitted", "not_enrolled"}:
        pending = _deferred_source_lease(names, "publication_capacity")
        pending["capacity"] = {key: capacity[key] for key in (
            "state", "reason", "available_bytes", "minimum_free_bytes",
            "required_bytes", "physical_free_bytes", "error_type",
        ) if key in capacity}
        return pending
    gate_path = opening_revision_gate_path(live_root)
    gate_path.parent.mkdir(parents=True, exist_ok=True)
    with gate_path.open("a+", encoding="utf-8") as gate_handle:
        gate_started = time.monotonic()
        while True:
            try:
                fcntl.flock(
                    gate_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB
                )
                break
            except BlockingIOError:
                if getattr(args, "once", True) is False:
                    return _deferred_source_lease(names, "opening_revision_gate")
                notify_systemd(
                    "WATCHDOG=1\n"
                    "STATUS=waiting for stable TW public opening revision gate "
                    f"elapsed={time.monotonic() - gate_started:.1f}s"
                )
                if _STOP.wait(
                    max(1.0, min(10.0, float(args.heartbeat_seconds) / 2.0))
                ):
                    raise RuntimeError(
                        "source-event monitor stopped while waiting for opening gate"
                    )
        freeze = active_opening_revision_freeze(
            live_root, observed=datetime.now(TAIPEI)
        )
        if freeze:
            return _deferred_opening_refresh(
                names,
                state_root=state_root,
                freeze=freeze,
            )
        if getattr(args, "once", True) is False:
            # Do not scan the historical calendar or build download commands
            # each time an existing immutable cold release holds its lease.
            # This is only a cheap negative preflight: the writer below still
            # acquires the real lock before it hashes, downloads or publishes.
            source_lock = live_root.parent / ".locks" / "tw-public-refresh.lock"
            source_lock.parent.mkdir(parents=True, exist_ok=True)
            with source_lock.open("a+") as probe:
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return _deferred_source_lease(names, "canonical_source")
        return _refresh_pending_serialized(
            names,
            state=state,
            live_root=live_root,
            state_root=state_root,
            specs_by_name=specs_by_name,
            args=args,
        )


def _refresh_pending_serialized(
    names: list[str],
    *,
    state: dict[str, Any],
    live_root: Path,
    state_root: Path,
    specs_by_name: Mapping[str, DatasetSpec],
    args: argparse.Namespace,
) -> dict[str, Any]:
    started = datetime.now(TAIPEI)
    run_id = started.strftime("%Y%m%dT%H%M%S%f")
    metadata_dir = state_root / "download_runs" / run_id
    names, calendar_refresh_needed = _calendar_advance_refresh_names(
        names,
        live_root=live_root,
        specs_by_name=specs_by_name,
        observed=started,
    )
    selector_names = _refresh_selector_names(names)
    phase = PublicationPhase(
        name="source_event",
        anchor=datetime_time(0, 0),
        selectors=tuple(selector_names),
        official_basis="observed official HTTP representation version change",
    )
    historical = [
        name
        for name in selector_names
        if specs_by_name[name].kind == "historical_json_table"
    ]
    download_args = _resilient_download_args(args)
    if historical and started.timetz().replace(tzinfo=None) < datetime_time(13, 30):
        try:
            end_date = _latest_completed_taiex_session(live_root, observed=started)
        except Exception as exc:
            # A transient calendar read/download failure is a dataset-level
            # blocker, not a daemon-fatal exception.  Persist it so the public
            # monitor can expose the failure and let the long-running process
            # retry with backoff instead of entering a systemd restart storm.
            completed_at = datetime.now(TAIPEI)
            rows = state.get("datasets")
            rows = dict(rows) if isinstance(rows, Mapping) else {}
            failed: list[dict[str, Any]] = []
            for name in names:
                row = rows[name]
                failures = int(row.get("consecutive_download_failures") or 0) + 1
                row["last_download_status"] = "blocked_taiex_session_calendar"
                row["last_download_error"] = str(exc)
                row["consecutive_download_failures"] = failures
                row["next_download_retry_at_taipei"] = (
                    completed_at
                    + timedelta(
                        seconds=min(60.0, 5.0 * (2 ** min(failures - 1, 4)))
                    )
                ).isoformat(timespec="seconds")
                failed.append(
                    {
                        "dataset": name,
                        "status": "blocked_taiex_session_calendar",
                        "message": "TAIFEX session calendar is temporarily unavailable",
                    }
                )
            payload = {
                "schema_version": SCHEMA_VERSION,
                "event_id": run_id,
                "status": "failed",
                "event_kind": (
                    "bootstrap"
                    if not state.get("bootstrap_completed_at_taipei")
                    else "version_change"
                ),
                "started_at_taipei": started.isoformat(timespec="seconds"),
                "completed_at_taipei": completed_at.isoformat(timespec="seconds"),
                "lock_wait_ms": 0.0,
                "triggered_dataset_count": len(names),
                "triggered_datasets": names,
                "accepted_dataset_count": 0,
                "accepted_datasets": [],
                "failed_dataset_count": len(failed),
                "failed_datasets": failed,
                "content_changed_datasets": [],
                "download_end_date": None,
                "commands": [],
                "return_codes": [],
                "metadata_dir": str(metadata_dir),
                "calendar_status": "unavailable",
                "calendar_error": str(exc),
            }
            _atomic_json(state_root / "events" / "latest.json", payload)
            _atomic_json(state_root / "events" / "runs" / f"{run_id}.json", payload)
            return payload
    else:
        end_date = "today"
    commands: list[list[str]] = []
    if calendar_refresh_needed:
        commands.append(
            _taiex_calendar_command(live_root=live_root, args=download_args)
        )
    commands.append(
        _download_command(
            live_root=live_root,
            metadata_dir=metadata_dir,
            phase=phase,
            args=download_args,
            end_date=end_date,
        )
    )
    lock_path = live_root.parent / ".locks" / "tw-public-refresh.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    before: dict[str, dict[str, object]] = {}
    after: dict[str, dict[str, object]] = {}
    return_codes: list[int] = []
    lock_started = time.perf_counter()
    with lock_path.open("a+", encoding="utf-8") as lock_handle:
        while True:
            try:
                fcntl.flock(
                    lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB
                )
                break
            except BlockingIOError:
                if getattr(args, "once", True) is False:
                    return _deferred_source_lease(names, "canonical_source")
                notify_systemd(
                    "WATCHDOG=1\nSTATUS=waiting for canonical TW public refresh lock"
                )
                if _STOP.wait(5.0):
                    raise RuntimeError("source-event monitor stopped while waiting for refresh lock")
        lock_wait_ms = (time.perf_counter() - lock_started) * 1000.0
        before = _file_hashes(live_root, names)
        for command in commands:
            process = subprocess.Popen(command, cwd=REPO_ROOT)
            command_started = time.monotonic()
            while process.poll() is None:
                notify_systemd(
                    "WATCHDOG=1\n"
                    f"STATUS=applying TW public source event pid={process.pid} "
                    f"elapsed={time.monotonic() - command_started:.1f}s"
                )
                if _STOP.wait(
                    max(1.0, min(10.0, float(args.heartbeat_seconds) / 2.0))
                ):
                    process.terminate()
                    try:
                        process.wait(timeout=30)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                    raise RuntimeError("source-event monitor stopped during refresh")
            return_codes.append(int(process.returncode))
            # Calendar refresh failure must not suppress unrelated source-event
            # downloads; the downloader remains the semantic authority.
        after = _file_hashes(live_root, names)
    report = _download_report(metadata_dir)
    accepted: list[str] = []
    failed: list[dict[str, Any]] = []
    rows = state.get("datasets")
    rows = dict(rows) if isinstance(rows, Mapping) else {}
    for name in names:
        result = report.get(name)
        status = str((result or {}).get("status") or "missing_report")
        if result is not None and status not in BLOCKING_DOWNLOAD_STATUSES:
            accepted.append(name)
            row = rows[name]
            row["applied_version"] = row.get("observed_version")
            row["last_applied_at_taipei"] = datetime.now(TAIPEI).isoformat(
                timespec="seconds"
            )
            row["last_download_status"] = status
            row["last_download_error"] = None
            row["consecutive_download_failures"] = 0
            row["pending_since_taipei"] = None
            row["next_download_retry_at_taipei"] = None
        else:
            row = rows[name]
            row["last_download_status"] = status
            row["last_download_error"] = (result or {}).get("message")
            download_failures = int(row.get("consecutive_download_failures") or 0) + 1
            row["consecutive_download_failures"] = download_failures
            row["next_download_retry_at_taipei"] = (
                datetime.now(TAIPEI)
                + timedelta(seconds=min(60.0, 5.0 * (2 ** min(download_failures - 1, 4))))
            ).isoformat(timespec="seconds")
            failed.append(
                {
                    "dataset": name,
                    "status": status,
                    "message": (result or {}).get("message"),
                }
            )
    completed_at = datetime.now(TAIPEI)
    payload = {
        "schema_version": SCHEMA_VERSION,
        "event_id": run_id,
        "status": "ok" if not failed else "partial" if accepted else "failed",
        "event_kind": "bootstrap" if not state.get("bootstrap_completed_at_taipei") else "version_change",
        "started_at_taipei": started.isoformat(timespec="seconds"),
        "completed_at_taipei": completed_at.isoformat(timespec="seconds"),
        "lock_wait_ms": lock_wait_ms,
        "triggered_dataset_count": len(names),
        "triggered_datasets": names,
        "accepted_dataset_count": len(accepted),
        "accepted_datasets": accepted,
        "failed_dataset_count": len(failed),
        "failed_datasets": failed,
        "content_changed_datasets": _changed_files(before, after),
        "download_end_date": end_date,
        "commands": commands,
        "return_codes": return_codes,
        "metadata_dir": str(metadata_dir),
    }
    _atomic_json(state_root / "events" / "latest.json", payload)
    _atomic_json(state_root / "events" / "runs" / f"{run_id}.json", payload)
    return payload


def _parquet_max_date(path: Path) -> str | None:
    try:
        # Same canonical alias/manifest resolution as the completed-session
        # consumer. The older adjacent physical Parquet may still exist.
        import polars as pl
        from stockagent.data.polars_io import scan_parquet

        value = (
            scan_parquet(path)
            .select(pl.col("date").cast(pl.Date, strict=False).max())
            .collect()
            .item()
        )
    except Exception:
        return None
    return value.isoformat() if value is not None else None


def _publish_event_close_receipt_if_ready(
    *,
    state: Mapping[str, Any],
    live_root: Path,
    state_root: Path,
    triggered_datasets: list[str],
    observed: datetime | None = None,
) -> dict[str, Any]:
    """Publish a close receipt from already accepted per-source event evidence.

    The probe is only a change detector.  Readiness still requires both
    downloader-applied source versions and both canonical parquet files to end
    on today's receipt-verified completed session.
    """

    current = (observed or datetime.now(TAIPEI)).astimezone(TAIPEI)
    result: dict[str, Any] = {
        "status": "not_applicable",
        "phase": CLOSE_EVENT_PHASE,
        "observed_at_taipei": current.isoformat(timespec="seconds"),
        "triggered_datasets": sorted(set(triggered_datasets)),
    }
    if (
        not set(triggered_datasets).intersection(CLOSE_EVENT_DATASETS)
        or current.timetz().replace(tzinfo=None) < datetime_time(13, 30)
    ):
        return result
    try:
        expected_date = _latest_completed_taiex_session(
            live_root,
            observed=current,
        )
    except Exception as exc:
        return {
            **result,
            "status": "waiting_source",
            "reason": "session_calendar_unavailable",
            "error": str(exc),
        }
    result["expected_date"] = expected_date
    if expected_date != current.date().isoformat():
        return {
            **result,
            "status": "waiting_source",
            "reason": "today_is_not_a_completed_session",
        }

    rows = state.get("datasets")
    rows = dict(rows) if isinstance(rows, Mapping) else {}
    errors: list[str] = []
    source_versions: dict[str, dict[str, Any]] = {}
    close_dates: dict[str, str | None] = {}
    for name in sorted(CLOSE_EVENT_DATASETS):
        row = rows.get(name)
        row = dict(row) if isinstance(row, Mapping) else {}
        observed_version = str(row.get("observed_version") or "")
        applied_version = str(row.get("applied_version") or "")
        download_status = str(row.get("last_download_status") or "")
        close_date = _parquet_max_date(live_root / f"{name}.parquet")
        close_dates[name] = close_date
        source_versions[name] = {
            "observed_version": observed_version,
            "applied_version": applied_version,
            "last_checked_at_taipei": row.get("last_checked_at_taipei"),
            "last_applied_at_taipei": row.get("last_applied_at_taipei"),
            "last_download_status": download_status,
            "effective_end_date": close_date,
        }
        if not observed_version or applied_version != observed_version:
            errors.append(f"{name}: observed version is not downloader-applied")
        if download_status in BLOCKING_DOWNLOAD_STATUSES or not download_status:
            errors.append(f"{name}: download status {download_status!r} is not accepted")
        if close_date != expected_date:
            errors.append(
                f"{name}: effective date {close_date!r} != {expected_date}"
            )
    if errors:
        return {
            **result,
            "status": "waiting_source",
            "reason": "official_close_incomplete",
            "close_dates": close_dates,
            "errors": errors,
        }

    identity_payload = {
        "expected_date": expected_date,
        "source_versions": {
            name: source_versions[name]["applied_version"]
            for name in sorted(source_versions)
        },
    }
    content_fingerprint = hashlib.sha256(
        json.dumps(identity_payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    receipt_root = state_root.parent / "publications" / CLOSE_EVENT_PHASE
    latest_path = receipt_root / "latest.json"
    previous = _read_json(latest_path)
    if (
        previous.get("status") == "ok"
        and previous.get("content_fingerprint") == content_fingerprint
    ):
        return {
            **result,
            "status": "ok",
            "expected_date": expected_date,
            "receipt": str(latest_path),
            "content_fingerprint": content_fingerprint,
            "reused": True,
        }

    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "status": "ok",
        "phase": CLOSE_EVENT_PHASE,
        "official_basis": (
            "event-observed official TWSE and TPEx daily close representations"
        ),
        "event_driven": True,
        "started_at_taipei": current.isoformat(timespec="seconds"),
        "completed_at_taipei": datetime.now(TAIPEI).isoformat(timespec="seconds"),
        "selected_dataset_count": len(CLOSE_EVENT_DATASETS),
        "selected_datasets": sorted(CLOSE_EVENT_DATASETS),
        "triggered_datasets": sorted(set(triggered_datasets)),
        "download_summary": {
            "end_date": expected_date,
            "daily_close_ready": True,
            "blocking_failed_count": 0,
            "incomplete_count": 0,
            "coverage_complete": True,
        },
        "source_event_receipt": str(state_root / "latest.json"),
        "source_versions": source_versions,
        "close_dates": close_dates,
        "content_fingerprint": content_fingerprint,
        "live_root": str(live_root),
    }
    _atomic_json(latest_path, payload)
    run_name = current.strftime("%Y%m%dT%H%M%S%f") + ".json"
    _atomic_json(receipt_root / "runs" / run_name, payload)
    return {
        **result,
        "status": "ok",
        "expected_date": expected_date,
        "receipt": str(latest_path),
        "content_fingerprint": content_fingerprint,
        "reused": False,
    }


def _finalize_completed_session_close_event(
    close_event: Mapping[str, Any],
    *,
    live_root: Path,
    state_root: Path,
    heartbeat_seconds: float,
) -> dict[str, Any]:
    """Immediately advance the derived close layer after an accepted event."""

    if close_event.get("status") != "ok":
        return {"status": "not_ready"}
    expected_date = str(close_event.get("expected_date") or "")[:10]
    completed_receipt_path = state_root.parent / "completed_session" / "latest.json"
    # An unchanged close version says nothing about later institutional,
    # lifecycle or feature inputs. Only the canonical finalizer can validate
    # the *current* dependency generation under its shared/write lease.
    command = [
        sys.executable,
        str(REPO_ROOT / "scripts" / "finalize_tw_public_completed_session.py"),
        "--live-root",
        str(live_root),
        "--publication-root",
        str(state_root.parent / "publications"),
        "--expected-date",
        expected_date,
        "--receipt",
        str(completed_receipt_path),
    ]
    try:
        before_receipt = completed_receipt_path.stat()
    except OSError:
        before_receipt = None
    started = time.monotonic()
    process = subprocess.Popen(command, cwd=REPO_ROOT)
    while process.poll() is None:
        notify_systemd(
            "WATCHDOG=1\n"
            f"STATUS=finalizing completed TW session pid={process.pid} "
            f"elapsed={time.monotonic() - started:.1f}s"
        )
        if _STOP.wait(max(1.0, min(10.0, float(heartbeat_seconds) / 2.0))):
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            raise RuntimeError("source-event monitor stopped during close finalization")
    completed = _read_json(completed_receipt_path)
    after = completed.get("after")
    try:
        after_receipt = completed_receipt_path.stat()
    except OSError:
        after_receipt = None
    accepted = (
        process.returncode == 0
        and after_receipt is not None
        and before_receipt != after_receipt
        and completed.get("status") == "ok"
        and completed.get("expected_date") == expected_date
        and isinstance(after, Mapping)
        and after.get("current") is True
    )
    capacity_deferred = (
        process.returncode == 75 and after_receipt is not None and before_receipt != after_receipt
        and completed.get("expected_date") == expected_date and completed.get("status") == "capacity_deferred"
    )
    return {
        "status": "ok" if accepted else "capacity_deferred" if capacity_deferred else "failed",
        "expected_date": expected_date,
        "return_code": int(process.returncode),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "command": command,
        "receipt": str(completed_receipt_path),
    }


def _derived_event_dependencies(live_root: Path) -> set[str] | None:
    """Read only small input manifests; None means route conservatively.

    This is a scheduling hint, never hash/date/coverage acceptance. Real source
    changes are already captured by the downloader's before/after fingerprints.
    No parquet scan or full source hashing belongs in the idle poll.
    """

    root = live_root.resolve(strict=False)
    names: set[str] = set()
    try:
        with live_tw_public_source_read_guard(root / "stocks"):
            for label, (relative, keys) in DERIVED_INPUT_RECEIPTS.items():
                path = root / relative
                limit = (FEATURE_DEPENDENCY_SUMMARY_MAX_BYTES if label == "public_features"
                         else DEPENDENCY_SUMMARY_MAX_BYTES)
                with path.open("rb") as handle:
                    payload = handle.read(limit + 1)
                if len(payload) > limit:
                    return None
                summary = json.loads(payload)
                if not isinstance(summary, Mapping):
                    return None
                receipts = list(iter_input_receipts(summary, keys))
                if not receipts:
                    return None
                archive_only = model_feature_receipt_exclusions(summary) if label == "public_features" else frozenset()
                for _key, receipt in receipts:
                    if _key == "source_receipts" and feature_receipt_is_archive_only(receipt, archive_only):
                        continue
                    raw_path = receipt.get("path") or receipt.get("name")
                    if not raw_path:
                        return None
                    source_path = Path(str(raw_path)).expanduser()
                    if not source_path.is_absolute():
                        source_path = root / source_path
                    source_path = source_path.resolve(strict=False)
                    if source_path.parent == root and source_path.suffix == ".parquet":
                        names.add(source_path.stem)
    except (OSError, UnicodeError, ValueError, TWPublicSourceUpdatePending):
        return None
    return names


def _queue_completed_session_reconcile(
    state: dict[str, Any],
    *,
    datasets: list[str],
    reason: str,
    observed: datetime,
) -> None:
    pending = state.get("completed_session_pending")
    pending = dict(pending) if isinstance(pending, Mapping) else {}
    # Dataset names alone cannot distinguish two revisions of the same table.
    pending["request_id"] = uuid.uuid4().hex
    pending.setdefault("first_pending_at_taipei", observed.isoformat(timespec="seconds"))
    pending["datasets"] = sorted(set(pending.get("datasets") or ()) | set(datasets))
    pending["reasons"] = sorted(set(pending.get("reasons") or ()) | {reason})
    if reason == "official_close_accepted":
        # Actual newly accepted closing evidence can resolve a publication
        # wait immediately; it must not inherit a prior not-ready retry delay.
        pending.pop("next_retry_at_taipei", None)
    state["completed_session_pending"] = pending


def _queue_completed_source_refresh(
    state: dict[str, Any],
    refresh: Mapping[str, Any],
    *,
    live_root: Path,
    observed: datetime,
) -> None:
    accepted = set(refresh.get("accepted_datasets") or ())
    changed = {
        str(row["dataset"])
        for row in refresh.get("content_changed_datasets") or ()
        if isinstance(row, Mapping) and row.get("dataset") in accepted
    }
    if not changed:
        return
    dependencies = _derived_event_dependencies(live_root)
    relevant = changed if dependencies is None else changed.intersection(dependencies)
    if relevant:
        _queue_completed_session_reconcile(
            state,
            datasets=sorted(relevant),
            reason="derived_source_content_changed",
            observed=observed,
        )


def _queue_unfinalized_stock_close_revision(
    state: dict[str, Any], *, state_root: Path, observed: datetime,
) -> None:
    """Use version ACKs to catch a late stock close missed by file-change routing.

    A weekend revision of the latest session cannot publish a same-day close
    event. The existing finalizer can verify and accept it with its real clock.
    These status files only enqueue work; the finalizer owns the source fence.
    """
    if state.get("completed_session_pending"):
        return
    path = state_root.parent / "completed_session" / "latest.json"
    receipt = _read_json(path)
    declared = receipt.get("source_publication_evidence")
    if receipt.get("source_publication_phase") != CLOSE_EVENT_PHASE or not isinstance(declared, dict):
        return
    prior = declared.get("source_versions")
    rows = state.get("datasets")
    close = _parse_timestamp(f"{receipt.get('expected_date')}T13:30:00+08:00")
    if not isinstance(prior, dict) or not isinstance(rows, dict) or close is None or observed < close:
        return
    changed = []
    for name in sorted(CLOSE_EVENT_DATASETS):
        previous, current = prior.get(name), rows.get(name)
        if not isinstance(previous, dict) or not isinstance(current, dict):
            return
        revision = current.get("applied_version")
        applied_at = _parse_timestamp(current.get("last_applied_at_taipei"))
        if (not isinstance(revision, str) or not revision
                or current.get("observed_version") != revision
                or current.get("last_download_status") not in {"ok", "up_to_date"}
                or applied_at is None or not close <= applied_at <= observed):
            return
        if revision != previous.get("applied_version"):
            changed.append(name)
    needs_retry = receipt.get("status") in {"failed", "capacity_deferred"}
    if changed or needs_retry:
        _queue_completed_session_reconcile(
            state, datasets=changed or sorted(CLOSE_EVENT_DATASETS),
            reason="stock_close_revision_unfinalized", observed=observed,
        )


@dataclass
class _CloseFlight:
    """Only the scanner owns/writes event state. The worker owns one finalizer."""
    pool: ThreadPoolExecutor
    future: Future | None = None
    claimed: dict[str, Any] | None = None


def _derive_completed_close(*, live_root, state_root, heartbeat_seconds, observed):
    expected_date = _latest_completed_taiex_session(live_root, observed=observed)
    return _finalize_completed_session_close_event(
        {"status": "ok", "expected_date": expected_date, "reused": False},
        live_root=live_root, state_root=state_root, heartbeat_seconds=heartbeat_seconds,
    )


def _drain_completed_session_reconcile(
    state: dict[str, Any],
    *,
    live_root: Path,
    state_root: Path,
    heartbeat_seconds: float,
    observed: datetime,
    flight: _CloseFlight | None = None,
) -> dict[str, Any] | None:
    pending = state.get("completed_session_pending")
    if flight is not None and flight.future is not None:
        if not flight.future.done():
            return {"status": "running", "request_id": flight.claimed["request_id"]}
        future, claimed = flight.future, flight.claimed
        flight.future = flight.claimed = None
        try:
            result = future.result()
        except Exception as exc:
            if _STOP.is_set():
                raise
            result = {"status": "failed", "error": str(exc)}
        return _finish_completed_session_reconcile(state, claimed, result)
    if not isinstance(pending, Mapping):
        return None
    # A close generation is tied to the completed exchange session, not
    # midnight. Permit its queued correction in the early quiet window, well
    # before protected source preparation. The original finalizer resolves and
    # verifies the completed session again; this does not permit today's close.
    local_time = observed.astimezone(TAIPEI).timetz().replace(tzinfo=None)
    if COMPLETED_RECONCILE_OVERNIGHT_END <= local_time < datetime_time(13, 30):
        return {"status": "waiting_close_window"}
    retry_at = _parse_timestamp(pending.get("next_retry_at_taipei"))
    if retry_at is not None and observed < retry_at:
        return {"status": "retry_deferred", "next_retry_at_taipei": retry_at.isoformat()}
    # Drain a short known source burst before building, but never let a failed
    # or permanently pending endpoint postpone known-good feature updates.
    first = _parse_timestamp(pending.get("first_pending_at_taipei")) or observed
    if (
        "official_close_accepted" not in (pending.get("reasons") or ())
        and (observed - first).total_seconds() < COMPLETED_RECONCILE_COALESCE_SECONDS
    ):
        dependencies = _derived_event_dependencies(live_root)
        remaining = [
            name
            for name, row in (state.get("datasets") or {}).items()
            if row.get("observed_version")
            and row.get("observed_version") != row.get("applied_version")
            and (dependencies is None or name in dependencies)
            and _download_retry_due(row, observed)
        ]
        if remaining:
            return {"status": "coalescing", "pending_source_datasets": sorted(remaining)}
    try:
        if flight is not None and not pending.get("request_id"):
            pending = state["completed_session_pending"] = {**pending, "request_id": uuid.uuid4().hex}
        _atomic_json(state_root / "latest.json", state)
        args = dict(live_root=live_root, state_root=state_root, heartbeat_seconds=heartbeat_seconds,
                    observed=observed)
        if flight is not None:
            flight.claimed = dict(pending)
            flight.future = flight.pool.submit(_derive_completed_close, **args)
            return {"status": "running", "request_id": pending["request_id"]}
        result = _derive_completed_close(**args)
    except Exception as exc:
        if _STOP.is_set():
            raise
        result = {"status": "failed", "error": str(exc)}
    return _finish_completed_session_reconcile(state, pending, result)


def _finish_completed_session_reconcile(state, pending, result):
    result["triggered_datasets"] = list(pending.get("datasets") or ())
    result["reasons"] = list(pending.get("reasons") or ())
    result["completed_at_taipei"] = datetime.now(TAIPEI).isoformat(timespec="seconds")
    result["request_id"] = pending.get("request_id")
    current = state.get("completed_session_pending")
    if not isinstance(current, Mapping) or current.get("request_id") != pending.get("request_id"):
        # Audit the older result but neither ACK nor back off newer work.
        result["superseded_request"] = True
    elif result["status"] == "ok":
        state.pop("completed_session_pending", None)
    else:
        pending = dict(pending)
        failures = int(pending.get("failure_count") or 0) + 1
        delay = min(300.0, 5.0 * 2 ** min(failures - 1, 6))
        pending.update(
            failure_count=failures,
            last_failure=result,
            next_retry_at_taipei=(datetime.now(TAIPEI) + timedelta(seconds=delay)).isoformat(
                timespec="seconds"
            ),
        )
        state["completed_session_pending"] = pending
    state["completed_session_finalize"] = result
    return result


def _summarize_state(
    state: dict[str, Any],
    *,
    specs: list[DatasetSpec],
    changed: list[str],
    observed: datetime | None = None,
) -> None:
    current = (observed or datetime.now(TAIPEI)).astimezone(TAIPEI)
    rows = state.get("datasets")
    rows = dict(rows) if isinstance(rows, Mapping) else {}
    observed_datasets = [
        name for name, row in rows.items() if row.get("observed_version")
    ]
    raw_failed_probes = [
        name for name, row in rows.items() if row.get("last_probe_status") == "failed"
    ]
    accepted_fallbacks: dict[str, str] = {}
    for shadow_name, replacement_name in DAILY_SUPERSEDED_DATASETS.items():
        if shadow_name not in raw_failed_probes:
            continue
        replacement = rows.get(replacement_name)
        replacement = dict(replacement) if isinstance(replacement, Mapping) else {}
        observed_version = replacement.get("observed_version")
        if (
            replacement.get("last_probe_status") == "ok"
            and observed_version
            and replacement.get("applied_version") == observed_version
            and replacement.get("last_download_status")
            not in BLOCKING_DOWNLOAD_STATUSES
        ):
            accepted_fallbacks[shadow_name] = replacement_name
    failed_probes = [
        name for name in raw_failed_probes if name not in accepted_fallbacks
    ]
    pending = [
        name
        for name, row in rows.items()
        if row.get("observed_version")
        and row.get("applied_version") != row.get("observed_version")
    ]
    deferred_until = _parse_timestamp(
        state.get("opening_apply_deferred_until_taipei")
    )
    configured_deferred = {
        str(name)
        for name in state.get("opening_apply_deferred_datasets", [])
    }
    deferred = (
        sorted(set(pending) & configured_deferred)
        if deferred_until is not None and current < deferred_until
        else []
    )
    blocking_pending = sorted(set(pending) - set(deferred))
    coverage = len(rows) == len(specs) and len(observed_datasets) == len(specs)
    state.update(
        {
            "status": (
                "ok"
                if coverage and not failed_probes and not blocking_pending
                else "warming"
                if not coverage
                else "degraded"
            ),
            "coverage_complete": coverage,
            "registered_dataset_count": len(specs),
            "monitored_dataset_count": len(rows),
            "observed_dataset_count": len(observed_datasets),
            "failed_probe_count": len(failed_probes),
            "failed_probe_datasets": sorted(failed_probes),
            # Preserve the physical endpoint failure as audit evidence while
            # keeping a verified canonical replacement from blocking the full
            # pre-open acceptance gate.  If the replacement is stale, pending,
            # or failed, the shadow endpoint immediately becomes blocking again.
            "raw_failed_probe_count": len(raw_failed_probes),
            "raw_failed_probe_datasets": sorted(raw_failed_probes),
            "nonblocking_shadow_failed_probe_count": len(accepted_fallbacks),
            "nonblocking_shadow_failed_probe_datasets": sorted(accepted_fallbacks),
            "accepted_source_fallbacks": dict(sorted(accepted_fallbacks.items())),
            "unapplied_event_count": len(pending),
            "unapplied_event_datasets": sorted(pending),
            "blocking_unapplied_event_count": len(blocking_pending),
            "blocking_unapplied_event_datasets": blocking_pending,
            "opening_apply_deferred": bool(deferred),
            "opening_apply_deferred_count": len(deferred),
            "opening_apply_deferred_datasets": deferred,
            "last_cycle_changed_count": len(changed),
            "last_cycle_changed_datasets": sorted(changed),
            "completed_session_reconcile_pending": bool(
                state.get("completed_session_pending")
            ),
            "source_counts": dict(
                sorted(Counter(spec.source for spec in specs).items())
            ),
            "updated_at_taipei": current.isoformat(timespec="seconds"),
        }
    )


def _due_specs(
    specs: list[DatasetSpec], state: Mapping[str, Any], observed: datetime
) -> list[DatasetSpec]:
    rows = state.get("datasets")
    rows = dict(rows) if isinstance(rows, Mapping) else {}
    due: list[DatasetSpec] = []
    for spec in specs:
        row = rows.get(spec.name)
        row = dict(row) if isinstance(row, Mapping) else {}
        next_at = _parse_timestamp(row.get("next_probe_at_taipei"))
        if next_at is None or next_at <= observed + timedelta(seconds=5):
            due.append(spec)
    return due


def _prioritize_unpublished_close_event(
    due: list[DatasetSpec],
    *,
    state: Mapping[str, Any],
    state_root: Path,
    observed: datetime,
    close_probe_interval_seconds: float,
) -> list[DatasetSpec]:
    """Keep the two close probes out of a slow full-source batch until ready."""

    if not _in_close_probe_window(observed):
        return due
    receipt = _read_json(
        state_root.parent / "publications" / CLOSE_EVENT_PHASE / "latest.json"
    )
    if (
        receipt.get("status") == "ok"
        and str(receipt.get("started_at_taipei") or "")[:10]
        == observed.astimezone(TAIPEI).date().isoformat()
    ):
        return due
    rows = state.get("datasets")
    rows = dict(rows) if isinstance(rows, Mapping) else {}
    critical: list[DatasetSpec] = []
    for spec in due:
        if spec.name in CLOSE_EVENT_DATASETS:
            critical.append(spec)
    # A pre-window probe may still carry its ordinary 60-second next-at value.
    # Re-evaluate the last observation against the five-second close clock so
    # the first event-window request is not delayed by that stale schedule.
    due_names = {spec.name for spec in critical}
    interval = timedelta(seconds=max(0.1, close_probe_interval_seconds))
    for name in sorted(CLOSE_EVENT_DATASETS - due_names):
        row = rows.get(name)
        row = dict(row) if isinstance(row, Mapping) else {}
        last_checked = _parse_timestamp(row.get("last_checked_at_taipei"))
        if last_checked is None or last_checked + interval <= observed:
            critical.append(DEFAULT_DATASETS[name])
    return critical


def _handle_stop(_signum: int, _frame: Any) -> None:
    _STOP.set()


def main() -> int:
    args = parse_args()
    for field in (
        "workers",
        "date_workers",
        "probe_workers",
        "timeout",
        "heartbeat_seconds",
        "fast_interval_seconds",
        "close_probe_interval_seconds",
        "medium_interval_seconds",
        "slow_interval_seconds",
    ):
        if float(getattr(args, field)) <= 0:
            raise ValueError(f"--{field.replace('_', '-')} must be positive")
    if int(args.retries) < 0:
        raise ValueError("--retries must be non-negative")
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    # One-shot checks must return their real result. Only the continuing
    # scanner overlaps HTTP observation with the existing fenced subprocess.
    if args.once or args.probe_only:
        return _run_source_monitor(args, flight=None)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="tw-close-finalizer") as pool:
        flight = _CloseFlight(pool)
        try:
            return _run_source_monitor(args, flight=flight)
        finally:
            if flight.future is not None and not flight.future.done():
                _STOP.set()  # the existing subprocess supervisor terminates/joins the child


def _run_source_monitor(args, *, flight):
    live_root = args.live_root.expanduser().resolve(strict=True)
    state_root = (
        args.state_root
        if args.state_root.is_absolute()
        else REPO_ROOT / args.state_root
    ).resolve(strict=False)
    state_path = state_root / "latest.json"
    specs = list(DEFAULT_DATASETS.values())
    specs_by_name = {spec.name: spec for spec in specs}
    state = _load_state(state_path, specs, args)
    state["runtime_contract"] = "completed_dependency_reconcile_v2"
    state["close_dispatch_contract"] = "observations_during_generation_fenced_close_v1"
    state["runtime_source_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    if not args.probe_only:
        # Recover already-applied non-close revisions and interrupted finalizers
        # once per owner, without redownloading or trusting an old current flag.
        _queue_completed_session_reconcile(
            state, datasets=[], reason="owner_startup_reconcile", observed=datetime.now(TAIPEI)
        )
    limiter = SharedRateLimiter(
        resolve_request_interval("tw_public", None), name="tw_public"
    )
    last_heartbeat = 0.0
    cycles = 0
    notify_systemd(
        "READY=1\nWATCHDOG=1\n"
        f"STATUS=monitoring {len(specs)} registered TW public datasets"
    )
    while not _STOP.is_set():
        observed = datetime.now(TAIPEI)
        due = _due_specs(specs, state, observed)
        due = _prioritize_unpublished_close_event(
            due,
            state=state,
            state_root=state_root,
            observed=observed,
            close_probe_interval_seconds=float(args.close_probe_interval_seconds),
        )
        notify_systemd(
            "WATCHDOG=1\n"
            f"STATUS=cycle due={len(due)} status={state.get('status', 'warming')}"
        )
        changed: list[str] = []
        if due:
            state["cycle_started_at_taipei"] = observed.isoformat(timespec="seconds")
            state["cycle_due_dataset_count"] = len(due)
            _summarize_state(state, specs=specs, changed=[])
            _atomic_json(state_path, state)
            results = _probe_specs(
                due,
                observed=observed,
                rows=state.get("datasets", {}),
                limiter=limiter,
                args=args,
            )
            changed = _apply_probe_results(
                state,
                results,
                specs_by_name=specs_by_name,
                args=args,
            )
        lease_wait = state.get("source_apply_lease_wait") or {}
        retry_at = _parse_timestamp(lease_wait.get("next_retry_at_taipei"))
        retry_apply = (not args.once and not args.probe_only and retry_at is not None
                       and observed >= retry_at and (flight is None or flight.future is None))
        if due or retry_apply:
            rows = state.get("datasets", {})
            pending = sorted(
                name
                for name, row in rows.items()
                if row.get("observed_version")
                and row.get("applied_version") != row.get("observed_version")
            )
            deriving = flight is not None and flight.future is not None
            if not pending:
                state.pop("source_apply_lease_wait", None)
            if args.no_bootstrap_refresh and not deriving:
                baseline_names = [
                    name
                    for name in pending
                    if rows[name].get("applied_version") is None
                    and int(rows[name].get("change_count") or 0) == 0
                ]
                for name in baseline_names:
                    rows[name]["applied_version"] = rows[name].get(
                        "observed_version"
                    )
                    rows[name]["pending_since_taipei"] = None
                if baseline_names:
                    state.setdefault(
                        "bootstrap_completed_at_taipei",
                        datetime.now(TAIPEI).isoformat(timespec="seconds"),
                    )
                pending = [name for name in pending if name not in baseline_names]
            refreshable_pending = [
                name
                for name in pending
                if name in changed
                or _download_retry_due(rows[name], datetime.now(TAIPEI))
            ]
            refreshable_pending = _bounded_refresh_names(
                refreshable_pending,
                maximum=int(
                    getattr(args, "max_refresh_datasets_per_cycle", 12)
                ),
            )
            if retry_apply and not refreshable_pending:
                state.pop("source_apply_lease_wait", None)
            # A downloader would wait on the same canonical write lease. Keep
            # observing real provider versions now; leave every unapplied
            # version visible and resume its original downloader after join.
            if refreshable_pending and not args.probe_only and not deriving:
                refresh_observed = datetime.now(TAIPEI)
                freeze = active_opening_revision_freeze(
                    live_root, observed=refresh_observed
                )
                if freeze:
                    deferred_until = str(
                        freeze["defer_apply_until_taipei"]
                    )
                    state["refresh_in_progress"] = False
                    state["opening_apply_deferred_until_taipei"] = deferred_until
                    state["opening_revision_frozen_at_taipei"] = freeze.get(
                        "frozen_at_taipei"
                    )
                    state["opening_apply_deferred_datasets"] = sorted(
                        refreshable_pending
                    )
                    # Force a prompt retry at lease expiry even for datasets
                    # whose normal probe interval is several minutes.
                    for name in refreshable_pending:
                        current_next = _parse_timestamp(
                            rows[name].get("next_probe_at_taipei")
                        )
                        freeze_until = _parse_timestamp(deferred_until)
                        if freeze_until is not None and (
                            current_next is None or current_next > freeze_until
                        ):
                            rows[name]["next_probe_at_taipei"] = deferred_until
                    refresh = _deferred_opening_refresh(
                        refreshable_pending,
                        state_root=state_root,
                        freeze=freeze,
                    )
                else:
                    state["refresh_in_progress"] = True
                    state["opening_apply_deferred_datasets"] = []
                    state["opening_apply_deferred_until_taipei"] = None
                    state["opening_revision_frozen_at_taipei"] = None
                    _summarize_state(state, specs=specs, changed=changed)
                    _atomic_json(state_path, state)
                    refresh = _refresh_pending(
                        refreshable_pending,
                        state=state,
                        live_root=live_root,
                        state_root=state_root,
                        specs_by_name=specs_by_name,
                        args=args,
                    )
                    close_event = _publish_event_close_receipt_if_ready(
                        state=state,
                        live_root=live_root,
                        state_root=state_root,
                        triggered_datasets=list(
                            refresh.get("accepted_datasets") or ()
                        ),
                    )
                    refresh["completed_session_close_event"] = close_event
                    _queue_completed_source_refresh(
                        state, refresh, live_root=live_root, observed=datetime.now(TAIPEI)
                    )
                    if close_event.get("status") == "ok" and (
                        close_event.get("reused") is not True
                        or bool(state.get("completed_session_pending"))
                    ):
                        _queue_completed_session_reconcile(
                            state,
                            datasets=list(refresh.get("accepted_datasets") or ()),
                            reason="official_close_accepted",
                            observed=datetime.now(TAIPEI),
                        )
                if refresh["status"] == "waiting_source_lease":
                    state["source_apply_lease_wait"] = refresh
                else:
                    state.pop("source_apply_lease_wait", None)
                    state["last_refresh"] = refresh
                if refresh["status"] == "deferred_opening_revision":
                    state["opening_apply_deferred_until_taipei"] = (
                        refresh.get("deferred_apply_until_taipei")
                    )
                    state["opening_revision_frozen_at_taipei"] = refresh.get(
                        "opening_revision_frozen_at_taipei"
                    )
                    state["opening_apply_deferred_datasets"] = sorted(
                        refreshable_pending
                    )
                elif refresh["status"] != "waiting_source_lease" and refresh["failed_dataset_count"] == 0:
                    state.setdefault(
                        "bootstrap_completed_at_taipei",
                        refresh["completed_at_taipei"],
                    )
                state["refresh_in_progress"] = False
            if due:
                state["cycle_completed_at_taipei"] = datetime.now(TAIPEI).isoformat(
                    timespec="seconds"
                )
                cycles += 1
        if due and not args.probe_only:
            _queue_unfinalized_stock_close_revision(
                state, state_root=state_root, observed=datetime.now(TAIPEI),
            )
        if not args.probe_only and (state.get("completed_session_pending") or
                                    (flight is not None and flight.future is not None)):
            # Commit the work before launching the existing serial finalizer.
            # A crash/stop between apply and build cannot lose its retry lane.
            finalize = _drain_completed_session_reconcile(
                state,
                live_root=live_root,
                state_root=state_root,
                heartbeat_seconds=float(args.heartbeat_seconds),
                observed=datetime.now(TAIPEI),
                flight=flight,
            )
            if finalize is not None and state.get("completed_session_dispatch") != finalize:
                state["completed_session_dispatch"] = finalize
                _atomic_json(state_path, state)
        if due or retry_apply:
            _summarize_state(state, specs=specs, changed=changed)
            _atomic_json(state_path, state)
        if time.monotonic() - last_heartbeat >= float(args.heartbeat_seconds):
            if not due:
                _summarize_state(state, specs=specs, changed=[])
                _atomic_json(state_path, state)
            print(
                json.dumps(
                    {
                        key: state.get(key)
                        for key in (
                            "status",
                            "coverage_complete",
                            "registered_dataset_count",
                            "observed_dataset_count",
                            "failed_probe_count",
                            "unapplied_event_count",
                            "last_cycle_changed_count",
                            "updated_at_taipei",
                        )
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                ),
                flush=True,
            )
            notify_systemd(
                "WATCHDOG=1\n"
                f"STATUS=status={state.get('status')} "
                f"observed={state.get('observed_dataset_count', 0)}/"
                f"{state.get('registered_dataset_count', len(specs))} "
                f"pending={state.get('unapplied_event_count', 0)}"
            )
            last_heartbeat = time.monotonic()
        if args.once and cycles >= 1:
            break
        _STOP.wait(1.0)
    _summarize_state(state, specs=specs, changed=[])
    state["stopped_at_taipei"] = datetime.now(TAIPEI).isoformat(
        timespec="seconds"
    )
    _atomic_json(state_path, state)
    notify_systemd("STOPPING=1\nSTATUS=source event monitor stopping")
    return 0 if state.get("status") == "ok" or args.probe_only else 1


if __name__ == "__main__":
    raise SystemExit(main())
