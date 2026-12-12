#!/usr/bin/env python3
"""Snapshot all non-duplicated TAIFEX OpenAPI datasets.

TAIFEX exposes many useful state tables only as rolling/current OpenAPI views.
This collector discovers the official Swagger catalog on every run and starts
an append-only point-in-time archive.  Large time-and-sales feeds and datasets
owned by existing canonical collectors are recorded as delegated rather than
duplicated.
"""

from __future__ import annotations

import argparse
import csv
from datetime import date, datetime, timezone
import gzip
import io
import json
from pathlib import Path
import re
import sys
import time
from typing import Final
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
import requests

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.common import SharedRateLimiter  # noqa: E402
from downloader.parquet_integrity import parquet_receipt_error  # noqa: E402
from stockagent.data.partitioned_parquet import ParquetSource, resolve_source  # noqa: E402
from scripts.download_taifex_public_history import (  # noqa: E402
    _atomic_write_bytes,
    _atomic_write_parquet,
    _relative,
    _sha256_bytes,
    _utc_now,
    _write_json,
)
from scripts.taifex_daily_download_common import sha256_path  # noqa: E402


CONTRACT_VERSION: Final[int] = 1
SWAGGER_URL: Final[str] = "https://openapi.taifex.com.tw/swagger.json"
API_BASE: Final[str] = "https://openapi.taifex.com.tw/v1"
USER_AGENT: Final[str] = "stockAgent/taifex-openapi-point-in-time-archive"

# These already have stronger canonical collectors and receipts.  The catalog
# manifest keeps the delegation explicit so absence here is not mistaken for a
# missing source.
DELEGATED_ENDPOINTS: Final[dict[str, str]] = {
    "/DailyMarketReportFut": "data_tw_public/taifex_daily_futures.parquet",
    "/DailyMarketReportOpt": "data_tw_public/taifex_daily_options.parquet",
    "/MarketDataOfMajorInstitutionalTradersGeneralBytheDate": (
        "data_tw_public/taifex_institutional_total.parquet"
    ),
    "/OpenInterestOfLargeTradersFutures": (
        "data_tw_public/taifex_large_trader_futures_oi.parquet"
    ),
    "/FinalSettlementPrice": "data_tw_public/taifex_final_settlement_price.parquet",
    "/TimeAndSalesData": "data_tw_shioaji_history plus official recent tick archive",
    "/OptionsTimeAndSalesData": (
        "data_tw_shioaji_history plus data_tw_index_derivatives_ticks"
    ),
    "/TimeAndSalesDataOnCalendarSpreadOrders": (
        "canonical transaction-tape collectors; intentionally not duplicated"
    ),
}


def _slug(path: str) -> str:
    value = re.sub(r"(?<!^)(?=[A-Z])", "_", path.strip("/"))
    return re.sub(r"[^a-z0-9]+", "_", value.casefold()).strip("_")


def _json_rows(payload: object) -> list[dict[str, object]]:
    if isinstance(payload, list):
        values = payload
    elif isinstance(payload, dict):
        values = [payload]
    else:
        values = [{"value": payload}]
    rows: list[dict[str, object]] = []
    for value in values:
        source = value if isinstance(value, dict) else {"value": value}
        row: dict[str, object] = {}
        for key, cell in source.items():
            if cell is None:
                row[str(key)] = None
            elif isinstance(cell, (dict, list)):
                row[str(key)] = json.dumps(
                    cell, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                )
            else:
                row[str(key)] = str(cell)
        rows.append(row)
    return rows


def _normalized_frame(
    payload: object,
    *,
    endpoint: str,
    captured_at: str,
    content_sha256: str,
) -> pd.DataFrame:
    rows = _json_rows(payload)
    if not rows:
        return pd.DataFrame()
    frame = pd.DataFrame(rows, dtype="string")
    frame.insert(0, "_source_path", endpoint)
    frame.insert(0, "_captured_at_utc", captured_at)
    frame.insert(0, "_content_sha256", content_sha256)
    return frame


def _receipt_path(root: Path, capture_date: date, endpoint: str, finite: bool) -> Path:
    return root / "receipts" / ("openapi_finite" if finite else "openapi") / capture_date.isoformat() / f"{_slug(endpoint)}.json"


def _valid_receipt(root: Path, capture_date: date, endpoint: str, *, finite: bool = False) -> dict[str, object] | None:
    receipt_path = _receipt_path(root, capture_date, endpoint, finite)
    if not receipt_path.is_file():
        return None
    try:
        payload = json.loads(receipt_path.read_text(encoding="utf-8"))
        if (
            payload.get("contract_version") != CONTRACT_VERSION
            or payload.get("endpoint") != endpoint
            or payload.get("capture_date") != capture_date.isoformat()
            or payload.get("status") not in {"complete", "source_empty"}
        ):
            return None
        raw_path = root / str(payload["raw_path"])
        if (
            not raw_path.is_file()
            or raw_path.stat().st_size != int(payload["raw_bytes"])
            or sha256_path(raw_path) != payload["raw_sha256"]
        ):
            return None
        if payload.get("status") == "complete":
            if parquet_receipt_error(root, {"parquet_path": payload["normalized_path"],
                    "parquet_size_bytes": payload["normalized_bytes"], "sha256": payload["normalized_sha256"],
                    "rows": payload["rows"]}):
                return None
        return payload
    except (KeyError, OSError, TypeError, ValueError, json.JSONDecodeError):
        return None


def _parse_structured_content(content: bytes, content_type: str) -> tuple[object, str]:
    probe = content.lstrip()
    if "json" in content_type.casefold() or probe.startswith((b"[", b"{")):
        return json.loads(content), "json"

    # Two endpoints advertised by the official Swagger catalog currently return
    # UTF-8 CSV with application/octet-stream. Sniff the body instead of
    # trusting the inconsistent Content-Type header.
    try:
        decoded = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        decoded = content.decode("cp950")
    if "\x00" in decoded or decoded.lstrip().startswith("<"):
        raise ValueError("expected tabular OpenAPI data")
    sample = decoded[:8192]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",")
    except csv.Error as exc:
        raise ValueError(f"unsupported structured content type {content_type!r}") from exc
    reader = csv.DictReader(io.StringIO(decoded), dialect=dialect)
    if not reader.fieldnames:
        raise ValueError("CSV response has no header")
    return list(reader), "csv"


def _fetch_structured(
    session: requests.Session,
    limiter: SharedRateLimiter,
    endpoint: str,
    *,
    attempts: int,
) -> tuple[bytes, object, str, dict[str, str], str]:
    url = API_BASE + endpoint
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            limiter.wait()
            response = session.get(url, timeout=180)
            response.raise_for_status()
            content = response.content
            content_type = str(response.headers.get("content-type") or "")
            payload, payload_format = _parse_structured_content(content, content_type)
            return (
                content,
                payload,
                _utc_now(),
                {key.lower(): value for key, value in response.headers.items()},
                payload_format,
            )
        except Exception as exc:
            last_error = exc
            if attempt == attempts:
                break
            response = getattr(exc, "response", None)
            retry_after = None if response is None else response.headers.get("Retry-After")
            if response is not None and response.status_code == 429:
                try:
                    delay = max(60.0, float(retry_after or 0.0))
                except ValueError:
                    delay = 60.0
                print(
                    f"[rate-limit] TAIFEX OpenAPI HTTP 429; cooling down {delay:.0f}s "
                    f"before attempt {attempt + 1}/{attempts}",
                    flush=True,
                )
            else:
                delay = min(30.0, float(2**attempt))
            limiter.defer(delay)
            time.sleep(min(delay, 60.0))
    detail = "unknown error" if last_error is None else f"{type(last_error).__name__}: {last_error}"
    raise RuntimeError(f"failed to fetch OpenAPI endpoint {endpoint}: {detail}") from last_error


def _persist(
    root: Path,
    *,
    capture_date: date,
    endpoint: str,
    content: bytes,
    payload: object,
    captured_at: str,
    headers: dict[str, str],
    payload_format: str,
    pending: Path | None = None,
    finite: bool = False,
) -> dict[str, object]:
    digest = _sha256_bytes(content)
    slug = _slug(endpoint)
    stored = gzip.compress(content, compresslevel=9, mtime=0)
    raw_path = root / "raw" / "openapi" / slug / f"{digest}.{payload_format}.gz"
    receipt_path = _receipt_path(root, capture_date, endpoint, finite)
    _atomic_write_bytes(raw_path, stored)
    if pending is not None and not pending.exists():
        _write_json(pending, dict(endpoint=endpoint, capture_date=capture_date.isoformat(),
            response_sha256=digest, format=payload_format, captured_at_utc=captured_at,
            content_type=headers.get("content-type") or ""))
    frame = _normalized_frame(
        payload,
        endpoint=endpoint,
        captured_at=captured_at,
        content_sha256=digest,
    )
    receipt: dict[str, object] = {
        "contract_version": CONTRACT_VERSION,
        "capture_date": capture_date.isoformat(),
        "endpoint": endpoint,
        "source_url": API_BASE + endpoint,
        "status": "complete" if not frame.empty else "source_empty",
        "rows": len(frame),
        "captured_at_utc": captured_at,
        "response_content_type": headers.get("content-type"),
        "response_format": payload_format,
        "response_bytes": len(content),
        "response_sha256": digest,
        "raw_path": _relative(raw_path, root),
        "raw_bytes": raw_path.stat().st_size,
        "raw_sha256": sha256_path(raw_path),
        "point_in_time_rule": "not_available_before_captured_at_utc",
    }
    if not frame.empty:
        logical = root / "shards" / "openapi" / slug / f"{digest}.parquet"
        normalized_path = resolve_source(logical)
        if not normalized_path.is_file():
            normalized_path = _atomic_write_parquet(frame, logical)
        receipt.update(
            normalized_path=_relative(normalized_path, root),
            normalized_bytes=normalized_path.stat().st_size,
            normalized_sha256=sha256_path(normalized_path),
        )
    _write_json(receipt_path, receipt)
    return receipt


def _recover_saved_capture(root: Path, day: date, failure: dict, manifest_time: datetime):
    """Recover only a capture bound by the failed run, raw response and dated normalized rows."""
    endpoint = failure["endpoint"]
    slug = _slug(endpoint)
    prefix = str(root / "shards/openapi" / slug) + "/"
    match = re.fullmatch(r"\[Errno 2\] No such file or directory: '"
                         + re.escape(prefix) + r"([a-f0-9]{64})\.parquet'", str(failure.get("error", "")))
    if not match:
        return None
    digest = match[1]
    raw_files = list((root / "raw/openapi" / slug).glob(digest + ".*.gz"))
    if len(raw_files) != 1 or raw_files[0].name not in {digest + ".json.gz", digest + ".csv.gz"}:
        return None
    raw = raw_files[0]
    content = gzip.decompress(raw.read_bytes())
    if _sha256_bytes(content) != digest:
        raise ValueError(f"stored response hash differs for {endpoint}")
    payload, fmt = _parse_structured_content(content, "")
    logical = root / "shards/openapi" / slug / (digest + ".parquet")
    current = resolve_source(logical)
    if not current.is_file():
        return None
    generations = [current]
    if current.name.startswith("generation_"):
        generations.extend(p for p in sorted(current.parent.glob("generation_*.json")) if p != current)
    for generation in generations:
        with ParquetSource(generation) as source:
            table = pa.Table.from_batches(source.iter_batches(use_threads=False), schema=source.schema)
            if not table.num_rows:
                continue
            stamp = table.column("_captured_at_utc")[0].as_py()
            observed = datetime.fromisoformat(stamp)
            if (observed.tzinfo is None or observed.astimezone(ZoneInfo("Asia/Taipei")).date() != day
                    or observed > manifest_time):
                continue
            expected = pa.Table.from_pandas(_normalized_frame(payload, endpoint=endpoint, captured_at=stamp,
                content_sha256=digest), preserve_index=False)
            if not table.equals(expected):
                continue
            receipt = dict(contract_version=CONTRACT_VERSION, capture_date=day.isoformat(), endpoint=endpoint,
                source_url=API_BASE + endpoint, status="complete", rows=source.rows, captured_at_utc=stamp,
                response_content_type=None, response_format=fmt, response_bytes=len(content),
                response_sha256=digest, raw_path=_relative(raw, root), raw_bytes=raw.stat().st_size,
                raw_sha256=sha256_path(raw), normalized_path=_relative(generation, root),
                normalized_bytes=generation.stat().st_size, normalized_sha256=sha256_path(generation),
                point_in_time_rule="not_available_before_captured_at_utc",
                recovery_basis="stored_raw_and_all_observed_rows_verified", reconciled_at_utc=_utc_now())
        _write_json(root / "receipts/openapi" / day.isoformat() / (slug + ".json"), receipt)
        return receipt
    return None


def recover_local(root: Path) -> dict:
    daily = root / "manifests/openapi"
    latest_path = root / "openapi_latest.json"
    latest = json.loads(latest_path.read_bytes())["capture_date"] if latest_path.is_file() else None
    repaired = {}
    for path in sorted(daily.glob("????-??-??.json")):
        before = path.read_bytes()
        manifest = json.loads(before)
        failures = manifest.get("failed_endpoints", [])
        day = date.fromisoformat(path.stem)
        if manifest.get("capture_date") != day.isoformat():
            raise ValueError("OpenAPI manifest date differs from its partition")
        if not failures:
            continue
        stamp = datetime.fromisoformat(manifest["captured_at_utc"])
        records = {row["endpoint"]: row for row in manifest["datasets"]}
        remaining = []
        for failure in failures:
            endpoint = failure["endpoint"]
            receipt = _valid_receipt(root, day, endpoint) or _recover_saved_capture(root, day, failure, stamp)
            if receipt is None:
                remaining.append(failure)
                continue
            records[endpoint] = {key: receipt[key] for key in ("endpoint", "status", "rows", "response_sha256")}
        count = len(failures) - len(remaining)
        if count:
            if len(records) + len(remaining) + len(manifest["delegated_endpoints"]) != manifest["catalog_endpoints"]:
                raise ValueError("OpenAPI recovered endpoint cardinality differs")
            evidence = root / "versions/openapi_receipt_repair" / path.stem / (_sha256_bytes(before) + ".json")
            _atomic_write_bytes(evidence, before)
            manifest.update(status="partial" if remaining else "complete", captured_endpoints=len(records),
                datasets=[records[k] for k in sorted(records)], failed_endpoints=remaining,
                reconciled_at_utc=_utc_now(), prior_manifest=_relative(evidence, root))
            _write_json(path, manifest)
            repaired[path.stem] = count
        if path.stem == latest and manifest.get("prior_manifest"):
            _write_json(latest_path, manifest)
    # Also finish a latest-pointer update interrupted after the dated commit.
    if latest and (daily / (latest + ".json")).is_file():
        newest = json.loads((daily / (latest + ".json")).read_bytes())
        if newest.get("prior_manifest") and newest != json.loads(latest_path.read_bytes()):
            _write_json(latest_path, newest)
    return {"provider_calls": 0, "repaired_by_capture_date": repaired, "repaired_receipts": sum(repaired.values())}


def _capture_missing_endpoint(root, day, endpoint, session, limiter, attempts, *, finite=False):
    import fcntl
    lock = root / "state/openapi_endpoint_locks" / (day.isoformat() + "-" + _slug(endpoint) + ".lock")
    lock.parent.mkdir(parents=True, exist_ok=True)
    with lock.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        prior = _valid_receipt(root, day, endpoint)
        if prior is None and finite:
            prior = _valid_receipt(root, day, endpoint, finite=True)
        if prior is not None:
            return prior
        # Bind the observation clock before the working-Parquet capacity gate. A retry can
        # publish exactly the original bytes and capture time without another provider call.
        slug = _slug(endpoint)
        pending = root / "state/openapi_pending" / ("finite" if finite else "daily") / day.isoformat() / (slug + ".json")
        if pending.is_file():
            record = json.loads(pending.read_bytes())
            digest, fmt = record["response_sha256"], record["format"]
            if (record["endpoint"] != endpoint or record["capture_date"] != day.isoformat()
                    or not re.fullmatch(r"[0-9a-f]{64}", digest) or fmt not in ("json", "csv")):
                raise ValueError("pending OpenAPI capture has a different identity")
            raw = root / "raw/openapi" / slug / (digest + "." + fmt + ".gz")
            content = gzip.decompress(raw.read_bytes())
            if _sha256_bytes(content) != digest:
                raise ValueError("pending OpenAPI response hash mismatch")
            captured_at = record["captured_at_utc"]
            headers = {"content-type": record["content_type"]}
            payload, detected = _parse_structured_content(content, headers["content-type"])
            if detected != fmt:
                raise ValueError("pending OpenAPI response format mismatch")
        else:
            content, payload, captured_at, headers, fmt = _fetch_structured(
                session, limiter, endpoint, attempts=attempts)
        result = _persist(root, capture_date=day, endpoint=endpoint, content=content, payload=payload,
                          captured_at=captured_at, headers=headers, payload_format=fmt, pending=pending, finite=finite)
        pending.unlink(missing_ok=True)
        return result


def _main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", default="data_taifex_public_history")
    today = datetime.now(ZoneInfo("Asia/Taipei")).date()
    parser.add_argument("--capture-date", type=date.fromisoformat, default=today)
    parser.add_argument("--repair-local", action="store_true", help="recover dated receipts from existing captures")
    parser.add_argument("--request-interval", type=float, default=1.0)
    parser.add_argument("--attempts", type=int, default=5)
    parser.add_argument("--endpoint", action="append", help="Capture a finite set through this owner without advancing the full catalog")
    args = parser.parse_args()
    if args.request_interval < 0.1:
        parser.error("--request-interval must be at least 0.1 seconds")
    if args.attempts < 1:
        parser.error("--attempts must be positive")

    root = Path(args.output_dir).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    if args.repair_local:
        print(json.dumps(recover_local(root)))
        return 0
    if args.capture_date != today:
        parser.error("a historical capture date requires stored observations; use --repair-local")
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    limiter = SharedRateLimiter(args.request_interval, name="taifex_openapi_catalog")
    limiter.wait()
    swagger_response = session.get(SWAGGER_URL, timeout=120)
    swagger_response.raise_for_status()
    swagger = swagger_response.json()
    endpoints = sorted(
        path
        for path, operations in swagger.get("paths", {}).items()
        if isinstance(operations, dict) and "get" in operations
    )
    if not endpoints:
        raise RuntimeError("official TAIFEX Swagger catalog contains no GET endpoints")
    all_endpoints = endpoints
    if args.endpoint:
        selected = set(args.endpoint)
        if not selected.issubset(set(endpoints) - set(DELEGATED_ENDPOINTS)):
            parser.error("--endpoint must select a GET endpoint owned by this collector")
        endpoints = sorted(selected)
    swagger_content = swagger_response.content
    swagger_digest = _sha256_bytes(swagger_content)
    swagger_path = root / "raw" / "openapi" / "swagger" / f"{swagger_digest}.json"
    _atomic_write_bytes(swagger_path, swagger_content)

    completed: list[dict[str, object]] = []
    failures: list[dict[str, str]] = []
    for index, endpoint in enumerate(endpoints, start=1):
        if endpoint in DELEGATED_ENDPOINTS:
            continue
        receipt = _valid_receipt(root, args.capture_date, endpoint)
        if receipt is None:
            try:
                receipt = _capture_missing_endpoint(root, args.capture_date, endpoint, session, limiter,
                                                    args.attempts, finite=bool(args.endpoint))
            except Exception as exc:
                failures.append({"endpoint": endpoint, "error": str(exc)})
                print(f"[openapi] failed {endpoint}: {exc}", flush=True)
                continue
        completed.append(
            {
                "endpoint": endpoint,
                "status": receipt["status"],
                "rows": receipt["rows"],
                "response_sha256": receipt["response_sha256"],
            }
        )
        print(
            f"[openapi] {index}/{len(endpoints)} {endpoint} "
            f"rows={receipt['rows']} status={receipt['status']}",
            flush=True,
        )

    manifest = {
        "contract_version": CONTRACT_VERSION,
        "dataset": "taifex_openapi_point_in_time_catalog",
        "status": "complete" if not failures else "partial",
        "capture_date": args.capture_date.isoformat(),
        "captured_at_utc": _utc_now(),
        "swagger_url": SWAGGER_URL,
        "swagger_path": _relative(swagger_path, root),
        "swagger_sha256": swagger_digest,
        "catalog_endpoints": len(endpoints),
        "captured_endpoints": len(completed),
        "delegated_endpoints": DELEGATED_ENDPOINTS,
        "failed_endpoints": failures,
        "datasets": completed,
        "point_in_time_rule": "not_available_before_receipt_captured_at_utc",
    }
    if args.endpoint:
        identity = _sha256_bytes("\n".join(endpoints).encode())
        manifest.update(dataset="taifex_openapi_finite_capture", requested_endpoints=endpoints,
                        catalog_endpoints=len(all_endpoints), delegated_endpoints=[])
        _write_json(root / "manifests/openapi_scopes" / args.capture_date.isoformat() / f"{identity}.json", manifest)
        print(json.dumps(manifest, ensure_ascii=False), flush=True)
        return 0 if not failures else 1
    manifest_path = root / "manifests" / "openapi" / f"{args.capture_date.isoformat()}.json"
    _write_json(manifest_path, manifest)
    _write_json(root / "openapi_latest.json", manifest)
    print(json.dumps(manifest, ensure_ascii=False, indent=2), flush=True)
    # Partial endpoint availability is visible in the manifest and retried on
    # the next run.  A total failure remains a service failure.
    return 0 if completed else 1


def main() -> int:
    from stockagent.data_sync.taifex_workspace_guard import cli_writer_guard
    with cli_writer_guard(default_output='data_taifex_public_history'):
        return _main()


if __name__ == "__main__":
    from downloader.common import run_source_cli
    raise SystemExit(run_source_cli(main))
