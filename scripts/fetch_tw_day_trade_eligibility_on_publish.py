#!/usr/bin/env python3
"""Fetch next-session TWSE/TPEx day-trade rules as soon as both publish.

The official TWSE TWTB4U master exposes its effective session date in every
row.  That date is the trigger and the holiday-safe source of truth: this
watcher never guesses the next session from weekdays.  It then requires the
TPEx response for the exact same date before invoking the existing downloader
and atomically updating the mutable live rule tree.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, time as datetime_time, timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.download_tw_public_data import (  # noqa: E402
    DEFAULT_DATASETS,
    TWSE_DAY_TRADE_OPENAPI_URL,
    _historical_cache_busted_url,
    _historical_request_info,
    _http_get,
    _parse_historical_response_content,
    _parse_roc_compact_date,
    _parse_twse_day_trade_openapi_payload,
)
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    require_exact_session_eligibility,
)


TAIPEI = ZoneInfo("Asia/Taipei")
_TWSE_UNCONDITIONAL_RECHECK_SECONDS = 60.0


class PublicationPending(RuntimeError):
    """The official next-session payload is not complete yet."""


@dataclass
class _TwseConditionalCache:
    result: dict[str, object] | None = None
    etag: str | None = None
    last_modified: str | None = None
    last_full_at: float = float("-inf")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live-root",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public"),
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=Path(
            "artifacts/data_refresh/tw_day_trade_eligibility/latest.json"
        ),
    )
    parser.add_argument("--poll-interval-seconds", type=float, default=2.0)
    parser.add_argument("--heartbeat-seconds", type=float, default=30.0)
    parser.add_argument("--max-wait-seconds", type=float, default=5400.0)
    parser.add_argument("--request-timeout-seconds", type=int, default=10)
    parser.add_argument(
        "--once",
        action="store_true",
        help="probe once instead of waiting; useful for health checks",
    )
    return parser.parse_args()


def _atomic_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _minimum_acceptable_rule_date(observed: datetime) -> date:
    local = observed.astimezone(TAIPEI)
    # At night the current-session master is stale; wait for a future-dated
    # master.  A Persistent timer started after reboot the next morning may
    # legitimately accept the current date.
    if local.timetz().replace(tzinfo=None) >= datetime_time(22, 0):
        return local.date() + timedelta(days=1)
    return local.date()


def _scheduled_publication_at(started: datetime) -> datetime:
    local = started.astimezone(TAIPEI)
    boundary = datetime.combine(
        local.date(), datetime_time(22, 30), tzinfo=TAIPEI
    )
    if local.timetz().replace(tzinfo=None) < datetime_time(12, 0):
        boundary -= timedelta(days=1)
    return boundary


def _probe_twse(
    *,
    timeout: int,
    minimum_date: date | None = None,
    cache: _TwseConditionalCache | None = None,
) -> dict[str, object]:
    url = _historical_cache_busted_url(TWSE_DAY_TRADE_OPENAPI_URL)
    conditional = (
        cache is not None
        and cache.result is not None
        and bool(cache.etag or cache.last_modified)
        and time.monotonic() - cache.last_full_at
        < _TWSE_UNCONDITIONAL_RECHECK_SECONDS
    )
    response = _http_get(
        url,
        timeout=timeout,
        verify_ssl=True,
        conditional_etag=cache.etag if conditional and cache else None,
        conditional_modified_since=(
            cache.last_modified if conditional and cache else None
        ),
        retries=0,
        retry_security_blocks=False,
    )
    status_code = int(getattr(response, "status_code", 200))
    if status_code == 304:
        if not conditional or cache is None or cache.result is None:
            raise PublicationPending("TWSE returned 304 without a validated local body")
        return {**cache.result, "http_status": 304, "body_bytes": 0}
    if status_code != 200:
        raise PublicationPending(f"TWSE OpenAPI returned HTTP {status_code}")
    try:
        payload = json.loads(response.content)
    except (TypeError, ValueError) as exc:
        raise PublicationPending("TWSE OpenAPI is not valid JSON yet") from exc
    if not isinstance(payload, list) or not payload:
        raise PublicationPending("TWSE OpenAPI has no rule rows yet")
    try:
        declared_dates = {
            _parse_roc_compact_date(str(row["Date"]))
            for row in payload
            if isinstance(row, dict) and "Date" in row
        }
    except (KeyError, TypeError, ValueError) as exc:
        raise PublicationPending("TWSE OpenAPI Date is not valid yet") from exc
    if len(declared_dates) != 1:
        raise PublicationPending(
            "TWSE OpenAPI does not declare exactly one session date"
        )
    trading_date = next(iter(declared_dates))
    # A stale declared session cannot satisfy the publication gate. Defer the
    # comparatively expensive complete table validation until its date can.
    rows = len(payload) if minimum_date and trading_date < minimum_date else (
        _parse_twse_day_trade_openapi_payload(payload, trading_date).height
    )
    result: dict[str, object] = {
        "trading_date": trading_date,
        "rows": rows,
        "url": TWSE_DAY_TRADE_OPENAPI_URL,
        "body_sha256": hashlib.sha256(response.content).hexdigest(),
    }
    if cache is not None:
        headers = getattr(response, "headers", {})
        cache.result = result
        cache.etag = str(headers.get("ETag") or "").strip() or None
        cache.last_modified = str(headers.get("Last-Modified") or "").strip() or None
        cache.last_full_at = time.monotonic()
    return {**result, "http_status": 200, "body_bytes": len(response.content)}


def _probe_tpex(trading_date: date, *, timeout: int) -> dict[str, object]:
    spec = DEFAULT_DATASETS["tpex_day_trade_eligibility"]
    base_url, response_kind = _historical_request_info(spec, trading_date)
    response = _http_get(
        _historical_cache_busted_url(base_url),
        timeout=timeout,
        verify_ssl=True,
        retries=0,
        retry_security_blocks=False,
    )
    try:
        frame, _suffix = _parse_historical_response_content(
            spec,
            trading_date,
            response.content,
            response_kind,
        )
    except Exception as exc:
        raise PublicationPending(
            f"TPEx exact-session rules are not complete yet: {exc}"
        ) from exc
    if frame.is_empty():
        raise PublicationPending("TPEx exact-session rules have no rows yet")
    return {
        "trading_date": trading_date,
        "rows": frame.height,
        "url": base_url,
        "body_sha256": hashlib.sha256(response.content).hexdigest(),
    }


def _download_command(*, live_root: Path, trading_date: date) -> list[str]:
    # The next-session date is deliberately newer than the completed TAIEX
    # archive. Exact row dates from both official rule sources are the gate;
    # requiring a not-yet-existent next-session index row would be impossible.
    return [
        sys.executable,
        str(REPO_ROOT / "downloader" / "download_tw_public_data.py"),
        "--mode",
        "daily",
        "--datasets",
        "twse_day_trade_eligibility",
        "tpex_day_trade_eligibility",
        # Publication admission concerns THIS exact rule date, not a replay
        # of the historical calendar. Preserve/merge older raw rule rows;
        # cancelled historical sessions must not block today's official list.
        "--start-date",
        trading_date.isoformat(),
        "--end-date",
        trading_date.isoformat(),
        "--same-session-rule-date",
        trading_date.isoformat(),
        "--require-taiex-session-calendar",
        "--output-dir",
        str(live_root),
        "--workers",
        "2",
        "--date-workers",
        "2",
        "--daily-overlap-days",
        "1",
        "--no-progress",
        "--no-write-run-metadata",
    ]


def _ready_coverage(
    live_root: Path, trading_date: date
) -> dict[str, object] | None:
    try:
        coverage = require_exact_session_eligibility(
            rule_data_dir=live_root,
            parquet_root=live_root / "stocks",
            trading_date=trading_date,
        )
    except (OSError, RuntimeError, ValueError):
        return None
    if not coverage or not all(
        bool(venue.get("covered")) for venue in coverage.values()
    ):
        return None
    return coverage


def _stable_existing_coverage(
    live_root: Path, trading_date: date
) -> dict[str, object] | None:
    """Reuse exact-session rules without waiting behind unrelated data writers.

    Compare the selected immutable generation and its source pointer on both
    sides of the read. The preserved legacy file can remain unchanged while
    today's official rule rows advance in the working generation.
    """
    paths = tuple(
        live_root / f"{venue}_day_trade_eligibility.parquet"
        for venue in ("twse", "tpex")
    )

    from stockagent.data.partitioned_parquet import resolve_source
    from stockagent.data.working_parquet import reference_path

    def signature() -> tuple[tuple[object, ...], ...] | None:
        try:
            return tuple(
                (str(selected), stat.st_dev, stat.st_ino, stat.st_size,
                 stat.st_mtime_ns, stat.st_ctime_ns, pointer_stat.st_ino if pointer_stat else None,
                 pointer_stat.st_size if pointer_stat else None,
                 pointer_stat.st_mtime_ns if pointer_stat else None)
                for path in paths
                for selected in (resolve_source(path),)
                for stat in (selected.stat(),)
                for pointer_stat in ((reference_path(path).stat()
                                      if reference_path(path).is_file() else None),)
            )
        except (OSError, ValueError):
            return None

    before = signature()
    if before is None:
        return None
    coverage = _ready_coverage(live_root, trading_date)
    return coverage if coverage is not None and signature() == before else None


def _last_rule_receipt(handle, key: str, day: date):
    """Read backwards in chunks. Historical repair shares the same journal.

    Skip only unambiguously older-session entries from this exact dataset.
    The first record for this session always wins, including a failed attempt.
    A later session, malformed history or a partial write cannot be bypassed.
    """
    end = os.fstat(handle.fileno()).st_size
    if not end:
        return None
    handle.seek(end - 1)
    if handle.read(1) != b"\n":
        return None
    end -= 1
    suffix = b""
    while end > 0:
        offset = max(0, end - 65536)
        handle.seek(offset)
        chunk = handle.read(end - offset)
        if len(chunk) != end - offset:
            return None
        lines = (chunk + suffix).split(b"\n")
        suffix = lines.pop(0) if offset else b""
        if len(suffix) > 65536:
            return None
        for line in reversed(lines):
            row = json.loads(line)
            if not isinstance(row, dict) or row.get("schema_version") != 1 or row.get("dataset") != key:
                return None
            observed = date.fromisoformat(row["date"])
            if row["date"] != observed.isoformat() or observed > day:
                return None
            if observed == day:
                return row
        end = offset
    return None


class PublicationCapacityPending(PublicationPending):
    """The requested date is verified but physical capacity is not ready."""


def _saved_rule_pair(root: Path, day: date):
    """Adopt only the latest complete, same-date pair from the native network journals.

    A previous downloader may have committed its immutable evidence before the
    data-volume gate rejected publication. Never search backward past a newer
    failure. No service decisions are made from these files directly.
    """
    from downloader import download_tw_public_data as d
    pair = {}
    for venue in ("twse", "tpex"):
        key = f"{venue}_day_trade_eligibility"
        spec = DEFAULT_DATASETS[key]
        journal = root / "state" / "journals" / f"{key}.jsonl"
        raw = root / "raw" / key / f"{day}.json"
        try:
            if journal.resolve(strict=True) != journal or raw.resolve(strict=True) != raw:
                return None
            with journal.open("rb") as handle:
                item = _last_rule_receipt(handle, key, day)
            if item is None:
                return None
            url, kind = ((TWSE_DAY_TRADE_OPENAPI_URL, "twse_day_trade_openapi_json")
                         if venue == "twse" else _historical_request_info(spec, day))
            expected = {"schema_version": 1, "dataset": key, "date": str(day),
                        "source": "network", "http_status": 200, "status": "data",
                        "url": url, "raw_path": raw.relative_to(root).as_posix(),
                        "error": None, "source_unavailable_reason": None}
            if (not isinstance(item, dict) or any(item.get(k) != v for k, v in expected.items())
                    or not 0 < raw.stat().st_size == item["raw_size"] <= 4 * 1024**2):
                return None
            stamp = datetime.fromisoformat(item["recorded_at_utc"])
            if stamp.tzinfo is None or stamp > datetime.now(TAIPEI):
                return None
            body = raw.read_bytes()
            digest = hashlib.sha256(body).hexdigest()
            if (len(body) != item["raw_size"]
                    or not digest == item["body_sha256"] == item["raw_sha256"]):
                return None
            frame, _ = _parse_historical_response_content(spec, day, body, kind)
            ids = frame["證券代號"].str.strip_chars()
            if (not frame.height == item["rows"] == ids.n_unique() or not frame.height
                    or ids.null_count() or "" in ids or frame["date"].unique().to_list() != [str(day)]):
                return None
            evidence = {"trading_date": day, "body_sha256": digest, "rows": frame.height,
                        "url": url, "http_status": 200, "body_bytes": 0,
                        "source": "verified_network_journal", "recorded_at_utc": item["recorded_at_utc"]}
            pair[venue] = (evidence, d._append_common_columns(
                frame, spec, fetched_at=item["recorded_at_utc"], url=url))
        except (OSError, IndexError, ValueError, KeyError, TypeError, d.HistoricalResponseError):
            return None
    return pair


def _canonical_rule_root(root: Path) -> bool:
    """Only the enrolled C-side live public store may use a finite rules lease."""
    anchor = REPO_ROOT / "service_data/stockagent-live/data_tw_public"
    return (root == anchor and root.resolve(strict=True) == root
            and root.samefile("/srv/stockagent-live/data_tw_public")
            and root.stat().st_dev == REPO_ROOT.stat().st_dev)


def _pair_growth(root: Path, day: date, pair) -> tuple[int, dict]:
    """Bound only the last native row group and the one new day per venue."""
    from stockagent.data import working_parquet as wp
    from stockagent.data.partitioned_parquet import ParquetSource

    current = _saved_rule_pair(root, day)
    if (not current or set(pair) != {"twse", "tpex"}
            or any(current[v][0] != pair[v][0] or not current[v][1].equals(pair[v][1])
                   for v in current)):
        raise PublicationPending("same-day network pair changed before reservation")
    bound, references = 0, {}
    for venue, (evidence, frame) in current.items():
        if (evidence["trading_date"] != day or evidence["source"] != "verified_network_journal"
                or not 0 < frame.height <= 65536):
            raise PublicationPending("not a finite verified rule pair")
        path = root / f"{venue}_day_trade_eligibility.parquet"
        reference = wp.reference_path(path)
        if not reference.is_file():
            raise PublicationPending("rule baseline needs ordinary adoption")
        with ParquetSource(wp.resolve_working_source(path)) as source:
            members = source.manifest["members"]
            if not members or source.manifest.get("partition_rows") != 65536:
                raise PublicationPending("unexpected native eligibility layout")
            footer = source.member_footers[-1]
            boundary = (sum(footer.row_group(i).total_byte_size for i in range(footer.num_row_groups))
                        if members[-1]["rows"] < 65536 else 0)
            references[path] = reference.read_bytes()
            # Match append_working_parquet's ordinary encoded-growth envelope.
            bound += 3 * (boundary + frame.to_arrow().nbytes) + 64 * 1024**2
    return bound, references


@contextmanager
def _rule_lease(root: Path, day: date, pair):
    """Reserve both native tails before holding the publisher lock."""
    from scripts.check_acquisition_capacity import priority_dispatch_status
    from stockagent.data_sync import cache_capacity as cache
    from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES

    if not _canonical_rule_root(root):
        raise PublicationCapacityPending("ineligible rules workspace")
    maximum, references = _pair_growth(root, day, pair)
    floor = cache.load_capacity_policy()["minimum_free_bytes"]
    if floor < 25 * 1024**3:
        raise PublicationCapacityPending("shared ledger floor unavailable")
    key = hashlib.sha256(("tw-public-rule-pair\0" + str(root)).encode()).hexdigest()
    try:
        check = priority_dispatch_status(root, additional_headroom_bytes=maximum + CONTROL_HEADROOM_BYTES)
        if check.get("state") != "admitted":
            raise PublicationCapacityPending(f"finite rule preflight refused: {check.get('reason')}")
        device = root.stat().st_dev
        controls = cache._control_directory(f"filesystem-{device}")
        if controls.stat().st_dev != device:
            raise PublicationCapacityPending("eligibility reservation on another filesystem")
        with cache.reserve_capacity(controls, key=key, maximum_growth_bytes=maximum,
                minimum_free_bytes=floor, capacity_bytes=2**63-1) as lease:
            total = floor + maximum + lease["other_reserved_growth_bytes"] + lease["control_bytes"]
            checked = cache._admit_backing_volume(root, total)
            if (type(checked.get("physical_free_bytes")) is not int
                    or checked["physical_free_bytes"] < total or checked.get("physical_volume") == "E:"):
                raise PublicationCapacityPending("eligibility backing capacity unverified")
            with cache.GenerationWriteBudget(maximum) as budget:
                yield budget, references
    except cache.CapacityDeferred as exc:
        raise PublicationCapacityPending(f"finite rules capacity: {exc.details.get('reason')}") from exc


def _append_reserved_rule(path, fresh, old, before_commit, lease):
    """Use the native stream writer for a proven, already-partitioned suffix only."""
    import pyarrow.parquet as pq
    from downloader.artifact_io import atomic_write_json, sha256_file
    from stockagent.data import working_parquet as wp
    from stockagent.data.ordered_parquet_stream import write_ordered_stream
    from stockagent.data.partitioned_parquet import ParquetSource

    budget, references = lease
    reference = wp.reference_path(path)
    prior = references[path]
    record = json.loads(prior)
    def unchanged():
        if reference.read_bytes() != prior or reference.is_symlink():
            raise PublicationPending("eligibility reference changed before commit")
        before_commit()

    unchanged()
    source = wp.resolve_working_source(path)
    target = source.parent.parent / (path.name + ".manifest.json")
    if (not target.is_file() or target.resolve(strict=True) != target
            or old.manifest is None or old.manifest["partition_rows"] != 65536):
        raise PublicationPending("not a native rule suffix")
    arrow = fresh.to_arrow()
    if not old.schema.remove_metadata().equals(arrow.schema.remove_metadata()):
        raise PublicationPending("rule schema changed")
    grain = old.manifest["partition_rows"]
    prefix = len(old.members) - int(old.manifest["members"][-1]["rows"] < grain)
    def batches():
        if prefix < len(old.members):
            with pq.ParquetFile(old.members[-1]) as tail:
                yield from tail.iter_batches(batch_size=grain, use_threads=False)
        yield from arrow.replace_schema_metadata(old.schema.metadata).to_batches(max_chunksize=grain)

    identity = {"contract": "provider_native_working_table_v1", "root": path.parent.name,
                "logical_name": path.name}
    with ParquetSource(target) as head:
        if head.manifest["manifest_sha256"] != old.manifest["manifest_sha256"]:
            raise PublicationPending("uncommitted eligibility head needs reconciliation")
    saved = write_ordered_stream(batches(), old.schema, target, partition_rows=grain,
        source_identity=identity, write_budget=budget, before_commit=unchanged,
        unchanged_prefix_members=prefix, prefix_manifest_sha256=old.manifest["manifest_sha256"],
        keep_existing_grain=True)
    new = Path(saved["immutable_manifest"])
    with ParquetSource(new) as verified:
        if verified.rows != old.rows + arrow.num_rows or saved["rows"] != verified.rows:
            raise PublicationPending("eligibility suffix row count changed")
        record.update(source_path=new.relative_to(path.parent).as_posix(),
                      source_sha256=sha256_file(new), rows=verified.rows, source_identity=identity)
    unchanged()
    budget.charge_json(record)
    atomic_write_json(reference, record, durable=True)


def _promote_saved_pair(root: Path, day: date, pair, *, lease=None) -> None:
    """Caller holds the public writer lease. Advance the ordinary native heads."""
    import polars as pl
    from types import SimpleNamespace
    from downloader import download_tw_public_data as d
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data.polars_io import scan_parquet
    from stockagent.data.working_parquet import append_working_parquet
    def unchanged():
        current = _saved_rule_pair(root, day)
        if not current or any(current[v][0] != pair[v][0] for v in ("twse", "tpex")):
            raise PublicationPending("official rule evidence changed during admission")
    unchanged()
    args = SimpleNamespace(mode="daily", start_date=str(day), end_date=str(day),
                           same_session_rule_date=str(day), require_taiex_session_calendar=True,
                           daily_overlap_days=1, refresh=False, include_weekends=False)
    plans = []
    for venue in ("twse", "tpex"):
        spec = DEFAULT_DATASETS[f"{venue}_day_trade_eligibility"]
        plan = d._plan_historical_download(spec, args, root)
        if plan.replace_output or plan.all_weekdays != {day} or list(plan.dates) != [day]:
            raise PublicationPending("rule recovery requires a single native session plan")
        frame = pair[venue][1]
        path = root / f"{spec.name}.parquet"
        source = ParquetSource(path)
        lazy = scan_parquet(path)
        dates = lazy.select("date").collect()["date"]
        if (not len(dates) or dates.null_count() or not dates.is_sorted() or dates[-1] > str(day)):
            raise PublicationPending("unexpected existing eligibility chronology")
        schema = lazy.collect_schema()
        if any(schema.get(name) != kind for name, kind in frame.schema.items()):
            raise PublicationPending("rule schema change requires ordinary correction")
        fresh = frame.select([pl.col(k) if k in frame.columns else pl.lit(None, dtype=t).alias(k)
                              for k, t in schema.items()])
        if dates[-1] == str(day):
            if not d._unchanged_historical_overlap(path, frame, refresh=False):
                raise PublicationPending("same-day official correction needs ordinary replacement")
            fresh = None
        plans.append((spec, plan, path, source, fresh))
    for spec, plan, path, source, fresh in plans:
        def guard():
            source.verify()
            unchanged()
        guard()
        if fresh is not None and lease is not None:
            _append_reserved_rule(path, fresh, source, guard, lease)
        elif fresh is not None:
            append_working_parquet(path, fresh, before_commit=guard, reserve_as_written=True,
                source_identity={"contract": "provider_native_working_table_v1",
                                 "root": root.name, "logical_name": path.name})
        unchanged()
        ok, missing = d._finish_historical_coverage_state(
            spec, args, root, plan, data_dates={day}, empty_dates=set(),
            errors={}, replacement_promoted=True)
        if not ok or missing:
            raise PublicationPending("native coverage state incomplete")


def _ensure_exact_session_coverage(
    live_root: Path, trading_date: date, *, timing_ms: dict[str, float] | None = None, saved=None
) -> tuple[dict[str, object], bool]:
    started = time.perf_counter()
    coverage = _stable_existing_coverage(live_root, trading_date)
    fast_check_done = time.perf_counter()
    if timing_ms is not None:
        timing_ms["stable_existing_check"] = round((fast_check_done - started) * 1000, 3)
    if coverage is not None:
        if timing_ms is not None:
            timing_ms["total"] = round((time.perf_counter() - started) * 1000, 3)
        return coverage, True
    if (saved is not None and _canonical_rule_root(live_root)
            and trading_date == _minimum_acceptable_rule_date(datetime.now(TAIPEI))):
        with _rule_lease(live_root, trading_date, saved) as lease:
            return _publish_verified_session(live_root, trading_date, timing_ms, saved, started, lease)
    # Never hold the shared publisher lease during a physical volume probe.
    from stockagent.data.working_parquet import admit_registered_source
    admission = admit_registered_source(live_root, 0)
    if admission.get("state") not in {"admitted", "not_enrolled"}:
        raise PublicationCapacityPending(
            f"eligibility publication deferred: {admission.get('reason')}; "
            f"physical_free_bytes={admission.get('physical_free_bytes')} "
            f"required_bytes={admission.get('required_bytes')}")
    return _publish_verified_session(live_root, trading_date, timing_ms, saved, started)


def _publish_verified_session(live_root, trading_date, timing_ms, saved, started, lease=None):
    lock_path = live_root.parent / ".locks" / "tw-public-refresh.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_handle:
        lock_started = time.perf_counter()
        try:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PublicationPending("another public source owns publication") from exc
        lock_acquired = time.perf_counter()
        if timing_ms is not None:
            timing_ms["producer_lock_wait"] = round((lock_acquired - lock_started) * 1000, 3)
        coverage = _ready_coverage(live_root, trading_date)
        locked_check_done = time.perf_counter()
        if timing_ms is not None:
            timing_ms["locked_existing_check"] = round(
                (locked_check_done - lock_acquired) * 1000, 3
            )
        reused = coverage is not None
        if coverage is None:
            if saved is not None:
                _promote_saved_pair(live_root, trading_date, saved, lease=lease)
            else:
                subprocess.run(
                    _download_command(live_root=live_root, trading_date=trading_date),
                    cwd=REPO_ROOT,
                    check=True,
                )
            if timing_ms is not None:
                timing_ms["official_download"] = round(
                    (time.perf_counter() - locked_check_done) * 1000, 3
                )
            coverage = _ready_coverage(live_root, trading_date)
        if coverage is None:
            raise RuntimeError("downloader completed without exact-session coverage")
    if timing_ms is not None:
        timing_ms["total"] = round((time.perf_counter() - started) * 1000, 3)
    return coverage, reused


def _write_run_receipts(
    receipt_path: Path,
    payload: dict[str, object],
    *,
    started: datetime,
) -> None:
    _atomic_json(receipt_path, payload)
    run_name = started.astimezone(TAIPEI).strftime("%Y%m%dT%H%M%S%f") + ".json"
    run_path = receipt_path.parent / "runs" / run_name
    _atomic_json(run_path, payload)


def _write_waiting_receipt(
    receipt_path: Path,
    *,
    started: datetime,
    scheduled_at: datetime,
    minimum_date: date,
    attempt_count: int,
    poll_interval_seconds: float,
    first_twse_observed_at: str | None,
    first_tpex_observed_at: str | None,
    both_sources_observed_at: str | None,
    last_error: str,
    live_root: Path,
    twse_transport: dict[str, int] | None = None,
    observed_rule_date: str | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": 1,
        "status": "waiting_source",
        "started_at": started.isoformat(),
        "updated_at": datetime.now(TAIPEI).isoformat(),
        "scheduled_publication_at": scheduled_at.isoformat(),
        "minimum_acceptable_rule_date": minimum_date.isoformat(),
        "attempt_count": attempt_count,
        "poll_interval_seconds": poll_interval_seconds,
        "first_twse_observed_at": first_twse_observed_at,
        "first_tpex_observed_at": first_tpex_observed_at,
        "both_sources_observed_at": both_sources_observed_at,
        "observed_rule_date": observed_rule_date,
        "last_error": last_error,
        "live_root": str(live_root),
        "twse_transport": dict(twse_transport or {}),
    }
    # ``latest`` is mutable liveness telemetry. Immutable run receipts remain
    # reserved for terminal success/timeout so waiting does not create one file
    # every heartbeat.
    _atomic_json(receipt_path, payload)
    return payload


def main() -> int:
    args = parse_args()
    if args.poll_interval_seconds <= 0:
        raise ValueError("--poll-interval-seconds must be positive")
    if args.heartbeat_seconds <= 0:
        raise ValueError("--heartbeat-seconds must be positive")
    if args.max_wait_seconds < 0:
        raise ValueError("--max-wait-seconds must be non-negative")
    if args.request_timeout_seconds <= 0:
        raise ValueError("--request-timeout-seconds must be positive")

    live_root = args.live_root.expanduser().resolve(strict=True)
    receipt_path = (
        args.receipt
        if args.receipt.is_absolute()
        else (REPO_ROOT / args.receipt)
    ).resolve(strict=False)
    started = datetime.now(TAIPEI)
    minimum_date = _minimum_acceptable_rule_date(started)
    scheduled_at = _scheduled_publication_at(started)
    deadline = time.monotonic() + float(args.max_wait_seconds)
    attempt_count = 0
    first_twse_observed_at: str | None = None
    first_tpex_observed_at: str | None = None
    both_sources_observed_at: str | None = None
    observed_rule_date: str | None = None
    last_error = "publication not observed"
    last_heartbeat = float("-inf")
    twse_cache = _TwseConditionalCache()
    twse_transport = {"full_bodies": 0, "not_modified": 0, "body_bytes": 0}

    _write_waiting_receipt(
        receipt_path,
        started=started,
        scheduled_at=scheduled_at,
        minimum_date=minimum_date,
        attempt_count=attempt_count,
        poll_interval_seconds=float(args.poll_interval_seconds),
        first_twse_observed_at=first_twse_observed_at,
        first_tpex_observed_at=first_tpex_observed_at,
        both_sources_observed_at=both_sources_observed_at,
        last_error=last_error,
        live_root=live_root,
        twse_transport=twse_transport,
    )
    last_heartbeat = time.monotonic()

    while True:
        attempt_count += 1
        try:
            probe_started = time.perf_counter()
            minimum_date = max(minimum_date, _minimum_acceptable_rule_date(datetime.now(TAIPEI)))
            saved = _saved_rule_pair(live_root, minimum_date)
            twse = saved["twse"][0] if saved is not None else _probe_twse(
                timeout=int(args.request_timeout_seconds),
                minimum_date=minimum_date,
                cache=twse_cache,
            )
            twse_done = time.perf_counter()
            if saved is not None:
                twse_transport["journal_pairs"] = twse_transport.get("journal_pairs", 0) + 1
            elif twse["http_status"] == 304:
                twse_transport["not_modified"] += 1
            else:
                twse_transport["full_bodies"] += 1
                twse_transport["body_bytes"] += int(twse["body_bytes"])
            trading_date = twse["trading_date"]
            assert isinstance(trading_date, date)
            if trading_date < minimum_date:
                raise PublicationPending(
                    "TWSE master is still stale: "
                    f"declared={trading_date.isoformat()} "
                    f"minimum={minimum_date.isoformat()}"
                )
            observed = datetime.now(TAIPEI)
            if observed_rule_date is not None and observed_rule_date != trading_date.isoformat():
                first_twse_observed_at = first_tpex_observed_at = both_sources_observed_at = None
                observed_rule_date = None
            first_twse_observed_at = first_twse_observed_at or observed.isoformat()
            tpex = saved["tpex"][0] if saved is not None else _probe_tpex(
                trading_date,
                timeout=int(args.request_timeout_seconds),
            )
            tpex_done = time.perf_counter()
            observed = datetime.now(TAIPEI)
            first_tpex_observed_at = first_tpex_observed_at or observed.isoformat()
            both_sources_observed_at = both_sources_observed_at or observed.isoformat()

            # Make the verified pair visible before waiting for the shared
            # publication lock. The broad 08:30 refresh must not get ahead of
            # this exact-day writer merely because its previous receipt is stale.
            if (observed_rule_date != trading_date.isoformat()
                    or time.monotonic() - last_heartbeat >= float(args.heartbeat_seconds)):
                observed_rule_date = trading_date.isoformat()
                _write_waiting_receipt(
                    receipt_path, started=started, scheduled_at=scheduled_at,
                    minimum_date=minimum_date, attempt_count=attempt_count,
                    poll_interval_seconds=float(args.poll_interval_seconds),
                    first_twse_observed_at=first_twse_observed_at,
                    first_tpex_observed_at=first_tpex_observed_at,
                    both_sources_observed_at=both_sources_observed_at,
                    last_error=last_error, live_root=live_root,
                    twse_transport=twse_transport, observed_rule_date=observed_rule_date,
                )
                last_heartbeat = time.monotonic()

            coverage_timing_ms: dict[str, float] = {}
            coverage, reused = _ensure_exact_session_coverage(
                live_root, trading_date, timing_ms=coverage_timing_ms, saved=saved
            )

            completed = datetime.now(TAIPEI)
            if trading_date < _minimum_acceptable_rule_date(completed):
                raise PublicationPending("rule session changed during publication")
            payload: dict[str, object] = {
                "schema_version": 1,
                "status": "ok",
                "started_at": started.isoformat(),
                "scheduled_publication_at": scheduled_at.isoformat(),
                "first_twse_observed_at": first_twse_observed_at,
                "first_tpex_observed_at": first_tpex_observed_at,
                "both_sources_observed_at": both_sources_observed_at,
                "completed_at": completed.isoformat(),
                "trading_date": trading_date.isoformat(),
                "minimum_acceptable_rule_date": minimum_date.isoformat(),
                "attempt_count": attempt_count,
                "poll_interval_seconds": float(args.poll_interval_seconds),
                "detection_after_schedule_ms": max(
                    0.0, (observed - scheduled_at).total_seconds() * 1000.0
                ),
                "twse": {**twse, "trading_date": trading_date.isoformat()},
                "tpex": {**tpex, "trading_date": trading_date.isoformat()},
                "coverage": coverage,
                "reused_existing_exact_session": reused,
                "coverage_stage_elapsed_ms": coverage_timing_ms,
                "probe_stage_elapsed_ms": {
                    "twse": round((twse_done - probe_started) * 1000, 3),
                    "tpex": round((tpex_done - twse_done) * 1000, 3),
                },
                "twse_transport": dict(twse_transport),
                "live_root": str(live_root),
            }
            _write_run_receipts(receipt_path, payload, started=started)
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
            return 0
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            if args.once or time.monotonic() >= deadline:
                failed_at = datetime.now(TAIPEI)
                payload = {
                    "schema_version": 1,
                    "status": "publication_pending_timeout",
                    "started_at": started.isoformat(),
                    "failed_at": failed_at.isoformat(),
                    "scheduled_publication_at": scheduled_at.isoformat(),
                    "minimum_acceptable_rule_date": minimum_date.isoformat(),
                    "attempt_count": attempt_count,
                    "poll_interval_seconds": float(args.poll_interval_seconds),
                    "first_twse_observed_at": first_twse_observed_at,
                    "first_tpex_observed_at": first_tpex_observed_at,
                    "both_sources_observed_at": both_sources_observed_at,
                    "last_error": last_error,
                    "twse_transport": dict(twse_transport),
                    "live_root": str(live_root),
                }
                _write_run_receipts(receipt_path, payload, started=started)
                print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
                return 75
            if time.monotonic() - last_heartbeat >= float(args.heartbeat_seconds):
                _write_waiting_receipt(
                    receipt_path,
                    started=started,
                    scheduled_at=scheduled_at,
                    minimum_date=minimum_date,
                    attempt_count=attempt_count,
                    poll_interval_seconds=float(args.poll_interval_seconds),
                    first_twse_observed_at=first_twse_observed_at,
                    first_tpex_observed_at=first_tpex_observed_at,
                    both_sources_observed_at=both_sources_observed_at,
                    last_error=last_error,
                    live_root=live_root,
                    twse_transport=twse_transport,
                    observed_rule_date=observed_rule_date,
                )
                last_heartbeat = time.monotonic()
            delay = float(args.poll_interval_seconds)
            if isinstance(exc, PublicationCapacityPending) and saved is not None:
                # No new network data or writer lock can change a volume
                # rejection. Rejoin the existing heartbeat and respect expiry.
                delay = min(max(delay, float(args.heartbeat_seconds)),
                            max(0.0, deadline - time.monotonic()))
            time.sleep(delay)


if __name__ == "__main__":
    raise SystemExit(main())
