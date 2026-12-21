#!/usr/bin/env python3
"""Serve sanitized, cached public views of both localhost dashboards."""

from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
import gzip
import hashlib
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import secrets
import stat as stat_module
import sys
import threading
import time
from typing import Any, Callable, Final, Mapping
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import ProxyHandler, build_opener
from weakref import WeakValueDictionary
import zlib
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.live.public_dashboards import (  # noqa: E402
    UnsafePublicDashboardPayload,
    sanitize_member_dashboard_payload,
    sanitize_taifex_history,
    sanitize_taifex_status,
    sanitize_tw_events,
    sanitize_tw_history,
    sanitize_tw_positions,
    sanitize_tw_signals,
    sanitize_tw_status,
)
from stockagent.service_layout import service_path
from stockagent.live.dashboard_updates import (
    DashboardUpdateHub,
    json_snapshot_metrics,
    metadata_signature,
    metadata_file_signature,
)  # noqa: E402
from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource  # noqa: E402
from stockagent.live.dashboard_access import (  # noqa: E402
    PERSONAL_RESEARCH_APIS,
    PERSONAL_RESEARCH_ROUTES,
    access_description,
    personal_research_reader,
    permitted_path,
    project_html,
    TW_LOCAL_ASSETS, TW_SHARED_ASSETS, tw_shell_assets, tw_asset_version, public_release_version,
)
from stockagent.live.public_quote_display import public_quote_display_policy  # noqa: E402
from stockagent.live import carried_valuation_view
from stockagent.live.benchmark_history_projection import (  # noqa: E402
    projection_head_path as benchmark_projection_head_path,
)
from stockagent.live.shioaji_api_dashboard import (  # noqa: E402
    build_shioaji_public_status,
)
from stockagent.live.finlab_dashboard import (  # noqa: E402
    build_finlab_public_status,
)
from stockagent.live.finmind_dashboard import (  # noqa: E402
    build_finmind_public_status,
)
from stockagent.live.news_dashboard import (  # noqa: E402
    build_news_public_status,
    news_snapshot_revision,
)
from stockagent.live.tej_dashboard import (  # noqa: E402
    STATUS_CACHE_SECONDS as TEJ_STATUS_CACHE_SECONDS,
    build_tej_public_status,
    build_tej_feature_page,
)
from stockagent.live.openbb_archive_dashboard import (  # noqa: E402
    build_openbb_public_history,
    build_openbb_public_status,
)
from stockagent.live.public_performance_history import (  # noqa: E402
    PublicPerformanceHistoryStore,
)
from stockagent.live.data_monitor_dashboard import (  # noqa: E402
    build_data_monitor_public_status,
    build_tw_public_monitor_status,
    project_data_monitor_summary,
)
from stockagent.live.data_monitor_providers import project_provider_detail  # noqa: E402
from stockagent.live.tick_inventory import KINDS as TICK_KINDS, MARKETS as TICK_MARKETS, tick_page  # noqa: E402
from stockagent.live.bar_inventory import GRAINS, SERIES_KINDS, series_page  # noqa: E402
from stockagent.data_sync.storage_monitor import public_status as storage_public_status, read_snapshot as read_storage_snapshot  # noqa: E402
from stockagent.live.data_monitor_api_contract import FeaturePageQuery  # noqa: E402
from stockagent.live.data_monitor_feature_projection import load_feature_projection  # noqa: E402
from stockagent.live.data_monitor_feature_receipt import (  # noqa: E402
    trusted_feature_preview,
    trusted_feature_snapshot,
    trusted_feature_source_pages,
)
from stockagent.live.data_monitor_feature_pages import (  # noqa: E402
    FEATURE_PREVIEW_LIMIT,
    FeaturePageIndex,
    feature_page_revision,
    page_from_source_rows,
)
from stockagent.live.tw_day_trade_dashboard import (  # noqa: E402
    DashboardSessionUnavailable,
    DashboardSnapshotChanged,
    DEFAULT_MAX_SOURCE_AGE_SECONDS,
    DEFAULT_OPENING_GATE_PATH,
    build_dashboard_event_page,
    build_dashboard_history_snapshot,
    build_dashboard_position_page,
    build_dashboard_revision,
    build_dashboard_signal_page,
    build_dashboard_snapshot,
    dashboard_session_clock,
    history_projection_work,
    warm_dashboard_session_indexes,
)
from stockagent.live import paper_journal  # noqa: E402
from stockagent.live.tw_day_trade_service_sync import (  # noqa: E402
    PaperReadChanged,
    SERVICE_SYNC_DURABLE_ACK_FILENAME,
    age_seconds,
    committed_paper_read_guard,
    committed_paper_history_read_guard,
    load_service_sync,
)
# Older pinned paper_journal releases report these races as PaperReadChanged.
# A gateway-only rollout must not require changing the engine's journal ABI.
PaperJournalProjectionChanged = getattr(paper_journal, "PaperJournalProjectionChanged", PaperReadChanged)
from stockagent.live.tw_day_trade_published_signals import (  # noqa: E402
    build_published_signal_snapshot,
)
from stockagent.live.tw_day_trade_research_candidates import (  # noqa: E402
    build_research_candidates, build_research_minute_replay,
)
from stockagent.live.tw_day_trade_live_snapshot import build_live_paper_snapshot  # noqa: E402
from stockagent.live.tw_day_trade_live_events import build_live_paper_events  # noqa: E402
from stockagent.live.tw_signal_research import (  # noqa: E402
    build_market_research, build_official_research_facts, build_panel_research, build_stock_official_history, build_stock_research,
    build_stock_score_attribution, market_research_query, panel_research_query, stock_attribution_query,
    stock_history_query, stock_research_query, stock_official_query, stock_versions_query, build_stock_versions,
)
from stockagent.live.tw_research_library import build_research_library, research_library_query  # noqa: E402


MAX_UPSTREAM_BYTES: Final[int] = 8 * 1024 * 1024
MAX_REQUEST_TARGET_BYTES: Final[int] = 2_048
PUBLIC_SIGNAL_LIMIT: Final[int] = 250
PUBLIC_EVENT_LIMIT: Final[int] = 250
PUBLIC_DETAIL_WINDOW_LIMIT: Final[int] = 1000
_WINDOW_ROUTES = frozenset(f"/{product}/api/{resource}" for product in ("tw-day-trade","tw-overnight")
                           for resource in ("signals","positions","events"))

MAX_CACHE_ENTRIES: Final[int] = 512
MAX_CACHE_BYTES: Final[int] = 128 * 1024 * 1024
MONITOR_STATUS_STALE_GRACE_SECONDS: Final[float] = 30.0
MAX_SHIOAJI_SNAPSHOT_BYTES: Final[int] = 1024 * 1024
MAX_SHIOAJI_SNAPSHOT_AGE_SECONDS: Final[float] = 60.0
OVERVIEW_STALE_GRACE_SECONDS: Final[float] = 5 * 60.0
OVERVIEW_PEER_WAIT_SECONDS: Final[float] = 8.0
HISTORY_STALE_GRACE_SECONDS: Final[float] = 15 * 60.0
# Minute snapshots can be 60 seconds apart. This is the maximum age of a
# verified, explicitly marked *old* response, never its freshness TTL.
LIVE_PAPER_RETAIN_SECONDS: Final[float] = 65.0
RECENT_EVENTS_RETAIN_SECONDS: Final[float] = 65.0
IMMUTABLE_ASSET_CACHE_CONTROL: Final[str] = "public, max-age=31536000, immutable"
_OPENER = build_opener(ProxyHandler({}))
_LATENCY_BUCKETS_MS: Final[tuple[float, ...]] = (
    0.25,
    0.5,
    1.0,
    2.0,
    4.0,
    8.0,
    16.0,
    32.0,
    64.0,
    125.0,
    250.0,
    500.0,
    1_000.0,
    2_000.0,
    5_000.0,
    10_000.0,
    30_000.0,
)
_SERVER_PHASES: Final[tuple[str, ...]] = (
    "cache_wait",
    "build",
    "write",
    "other",
)
_CACHE_OUTCOMES: Final[frozenset[str]] = frozenset(
    {
        "background_build",
        "build",
        "coalesced_hit",
        "fresh_hit",
        "live_paper_retained",
        "revision_build",
        "revision_coalesced",
        "revision_log_failed",
        "revision_refresh_failed",
        "revision_stale_hit",
        "stale_hit",
        "static_build",
        "static_hit",
    }
)
_TRAFFIC_HISTORY_RANGES: Final[dict[str, tuple[int, int]]] = {
    "1h": (3_600, 60),
    "24h": (86_400, 900),
    "7d": (7 * 86_400, 3_600),
    "30d": (30 * 86_400, 6 * 3_600),
    "90d": (90 * 86_400, 86_400),
}
_PUBLIC_API_ROUTES: Final[frozenset[str]] = frozenset(
    {
        "/api/overview",
        "/api/access",
        "/taifex/api/status",
        "/taifex/api/history",
        "/tw-day-trade/api/status",
        "/tw-day-trade/api/history",
        "/tw-day-trade/api/positions",
        "/tw-day-trade/api/public-data-status",
        "/tw-day-trade/api/revision",
        "/tw-day-trade/api/updates",
        "/tw-day-trade/api/summary",
        "/tw-day-trade/api/signals",
        "/tw-day-trade/api/published-signals",
        "/tw-day-trade/api/research-candidates",
        "/tw-day-trade/api/research-minute",
        "/tw-day-trade/api/stock-research",
        "/tw-day-trade/api/stock-score-attribution",
        "/tw-day-trade/api/stock-signal-versions",
        "/tw-day-trade/api/research-library",
        "/tw-day-trade/api/stock-official-history",
        "/tw-day-trade/api/stock-profile",
        "/tw-day-trade/api/market-observations",
        "/tw-day-trade/api/market-research",
        "/tw-day-trade/api/research-features",
        "/tw-day-trade/api/live-snapshot",
        "/tw-day-trade/api/live-events",
        "/tw-day-trade/api/events",
        "/tw-overnight/api/status",
        "/tw-overnight/api/history",
        "/tw-overnight/api/positions",
        "/tw-overnight/api/public-data-status",
        "/tw-overnight/api/revision",
        "/tw-overnight/api/updates",
        "/tw-overnight/api/summary",
        "/tw-overnight/api/signals",
        "/tw-overnight/api/events",
        "/shioaji/api/status",
        "/finlab/api/status",
        "/finmind/api/status",
        "/news/api/status",
        "/tej/api/status",
        "/tej/api/features",
        "/openbb/api/status",
        "/openbb/api/history",
        "/data-monitor/api/status",
        "/data-monitor/api/summary",
        "/data-monitor/api/details",
        "/data-monitor/api/provider",
        "/data-monitor/api/ticks",
        "/data-monitor/api/series",
        "/data-monitor/api/storage",
        "/data-monitor/api/features",
        "/data-monitor/api/features/page",
        "/training/api/status",
        "/training/api/live",
        "/training/api/live-loss",
        "/training/api/experiment",
        "/training/api/history",
        "/training/api/final-folds",
        "/traffic/api/status",
        "/traffic/api/history",
    }
)
_PUBLIC_PAGE_ROUTES: Final[frozenset[str]] = frozenset(
    {
        "/",
        "/taifex/",
        "/tw-day-trade/",
        "/tw-day-trade/stock/",
        "/tw-day-trade/market/",
        "/tw-overnight/",
        "/shioaji/",
        "/finlab/",
        "/finmind/",
        "/news/",
        "/tej/",
        "/openbb/",
        "/data-monitor/",
        "/data-monitor/providers/{provider}/",
        "/training/",
        "/training/experiment/",
        "/training/history/",
        "/traffic/",
    }
)
_QUERY_API_ROUTES: Final[frozenset[str]] = frozenset(
    {
        "/taifex/api/history",
        "/tw-day-trade/api/status",
        "/tw-day-trade/api/history",
        "/tw-day-trade/api/summary",
        "/tw-day-trade/api/positions",
        "/tw-day-trade/api/signals",
        "/tw-day-trade/api/research-minute",
        "/tw-day-trade/api/stock-research",
        "/tw-day-trade/api/stock-score-attribution",
        "/tw-day-trade/api/stock-signal-versions",
        "/tw-day-trade/api/research-library",
        "/tw-day-trade/api/stock-official-history",
        "/tw-day-trade/api/stock-profile",
        "/tw-day-trade/api/market-observations",
        "/tw-day-trade/api/market-research",
        "/tw-day-trade/api/research-features",
        "/tw-day-trade/api/events",
        "/openbb/api/history",
        "/data-monitor/api/provider",
        "/data-monitor/api/ticks",
        "/data-monitor/api/series",
        "/data-monitor/api/features/page",
        "/training/api/live-loss",
        "/training/api/experiment",
        "/tej/api/features",
        "/tw-overnight/api/status",
        "/tw-overnight/api/history",
        "/tw-overnight/api/summary",
        "/tw-overnight/api/positions",
        "/tw-overnight/api/signals",
        "/tw-overnight/api/events",
        "/traffic/api/history",
    }
)


class InvalidPublicRequest(ValueError):
    """A caller-controlled query error that is safe to report as HTTP 400."""


def _public_detail_limit(query: dict[str, list[str]], offset: int, page_limit: int) -> int:
    """Normal pages stay small; only a bounded offset-zero refresh is atomic."""
    size = int(query.get("limit", [str(page_limit)])[0])
    if size < 1:
        raise InvalidPublicRequest("limit must be positive")
    if "window" not in query:
        return min(size, page_limit)
    if query["window"] != ["1"] or offset != 0 or not page_limit < size <= PUBLIC_DETAIL_WINDOW_LIMIT:
        raise InvalidPublicRequest("invalid bounded detail refresh window")
    return size


class PublicRouteNotFound(KeyError):
    """An unknown public route, distinct from an internal mapping failure."""


@dataclass(frozen=True)
class PreparedResponse:
    body: bytes
    gzip_body: bytes
    content_type: str
    etag: str
    gzip_etag: str
    cache_control: str
    cache_deadline_epoch: float | None = None
    retained_paper_view: bool = False

    @property
    def resident_bytes(self) -> int:
        """Bytes retained by the in-process raw and gzip response variants."""

        return len(self.body) + (
            0 if self.gzip_body is self.body else len(self.gzip_body)
        )


@dataclass
class CacheEntry:
    expires_at: float
    stale_until: float
    response: PreparedResponse
    last_accessed_at: float
    published_at: float
    paper_readback_scope: str | None = None


@dataclass
class RevisionBuildJob:
    cache_key: str
    revision_token: str
    builder: Callable[[], PreparedResponse]
    first_requested_at: float
    latest_requested_at: float
    superseded_pending_requests: int = 0


@dataclass
class StaticCacheEntry:
    signature: tuple[int, ...]
    response: PreparedResponse
    dependencies: tuple[Path, ...] = ()


@dataclass
class LatencyAggregate:
    samples: int = 0
    latency_sum_ms: float = 0.0
    latency_max_ms: float = 0.0
    latency_histogram: list[int] = field(
        default_factory=lambda: [0] * (len(_LATENCY_BUCKETS_MS) + 1)
    )

    def record(self, latency_ms: float) -> None:
        value = max(0.0, float(latency_ms))
        self.samples += 1
        self.latency_sum_ms += value
        self.latency_max_ms = max(self.latency_max_ms, value)
        bucket_index = bisect_left(_LATENCY_BUCKETS_MS, value)
        self.latency_histogram[bucket_index] += 1

    def merge(self, other: LatencyAggregate) -> None:
        self.samples += other.samples
        self.latency_sum_ms += other.latency_sum_ms
        self.latency_max_ms = max(self.latency_max_ms, other.latency_max_ms)
        for index, value in enumerate(other.latency_histogram):
            self.latency_histogram[index] += value

    def to_payload(self) -> dict[str, Any]:
        return {
            "samples": self.samples,
            "latency_sum_ms": round(self.latency_sum_ms, 6),
            "latency_max_ms": round(self.latency_max_ms, 6),
            "latency_histogram": list(self.latency_histogram),
        }

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> LatencyAggregate:
        result = cls()
        try:
            histogram = [max(0, int(value)) for value in payload.get("latency_histogram", [])]
            if len(histogram) != len(_LATENCY_BUCKETS_MS) + 1:
                return result
            result.samples = max(0, int(payload.get("samples") or 0))
            result.latency_sum_ms = max(0.0, float(payload.get("latency_sum_ms") or 0.0))
            result.latency_max_ms = max(0.0, float(payload.get("latency_max_ms") or 0.0))
            if (
                not math.isfinite(result.latency_sum_ms)
                or not math.isfinite(result.latency_max_ms)
                or result.samples != sum(histogram)
                or (result.samples == 0 and (result.latency_sum_ms or result.latency_max_ms))
                or (result.samples > 0 and result.latency_sum_ms < result.latency_max_ms)
            ):
                return cls()
            result.latency_histogram = histogram
        except (TypeError, ValueError, OverflowError):
            return cls()
        return result


@dataclass
class TrafficAggregate:
    requests: int = 0
    response_body_bytes: int = 0
    latency_sum_ms: float = 0.0
    latency_max_ms: float = 0.0
    errors: int = 0
    api_requests: int = 0
    page_requests: int = 0
    asset_requests: int = 0
    latency_histogram: list[int] = field(
        default_factory=lambda: [0] * (len(_LATENCY_BUCKETS_MS) + 1)
    )
    phases: dict[str, LatencyAggregate] = field(default_factory=dict)

    def record(
        self,
        *,
        latency_ms: float,
        response_body_bytes: int,
        status: int,
        route_kind: str,
        phase_durations_ms: Mapping[str, float] | None = None,
    ) -> None:
        self.requests += 1
        self.response_body_bytes += max(0, int(response_body_bytes))
        latency_value = max(0.0, float(latency_ms))
        self.latency_sum_ms += latency_value
        self.latency_max_ms = max(self.latency_max_ms, latency_value)
        self.errors += int(status >= 400)
        self.api_requests += int(route_kind == "api")
        self.page_requests += int(route_kind == "page")
        self.asset_requests += int(route_kind == "asset")
        bucket_index = bisect_left(_LATENCY_BUCKETS_MS, latency_value)
        self.latency_histogram[bucket_index] += 1
        for phase, phase_latency in (phase_durations_ms or {}).items():
            if phase not in _SERVER_PHASES:
                continue
            self.phases.setdefault(phase, LatencyAggregate()).record(phase_latency)

    def merge(self, other: TrafficAggregate) -> None:
        self.requests += other.requests
        self.response_body_bytes += other.response_body_bytes
        self.latency_sum_ms += other.latency_sum_ms
        self.latency_max_ms = max(self.latency_max_ms, other.latency_max_ms)
        self.errors += other.errors
        self.api_requests += other.api_requests
        self.page_requests += other.page_requests
        self.asset_requests += other.asset_requests
        for index, value in enumerate(other.latency_histogram):
            self.latency_histogram[index] += value
        for phase, aggregate in other.phases.items():
            self.phases.setdefault(phase, LatencyAggregate()).merge(aggregate)

    def to_payload(self) -> dict[str, Any]:
        return {
            "requests": self.requests,
            "response_body_bytes": self.response_body_bytes,
            "latency_sum_ms": round(self.latency_sum_ms, 6),
            "latency_max_ms": round(self.latency_max_ms, 6),
            "errors": self.errors,
            "api_requests": self.api_requests,
            "page_requests": self.page_requests,
            "asset_requests": self.asset_requests,
            "latency_histogram": list(self.latency_histogram),
            "phases": {
                phase: aggregate.to_payload()
                for phase, aggregate in sorted(self.phases.items())
            },
        }

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> TrafficAggregate:
        result = cls()
        try:
            histogram = [max(0, int(value)) for value in payload.get("latency_histogram", [])]
            if len(histogram) != len(_LATENCY_BUCKETS_MS) + 1:
                return result
            result.requests = max(0, int(payload.get("requests") or 0))
            result.response_body_bytes = max(0, int(payload.get("response_body_bytes") or 0))
            result.latency_sum_ms = max(0.0, float(payload.get("latency_sum_ms") or 0.0))
            result.latency_max_ms = max(0.0, float(payload.get("latency_max_ms") or 0.0))
            result.errors = max(0, int(payload.get("errors") or 0))
            result.api_requests = max(0, int(payload.get("api_requests") or 0))
            result.page_requests = max(0, int(payload.get("page_requests") or 0))
            result.asset_requests = max(0, int(payload.get("asset_requests") or 0))
            if (
                not math.isfinite(result.latency_sum_ms)
                or not math.isfinite(result.latency_max_ms)
                or result.requests != sum(histogram)
                or (result.requests == 0 and (result.latency_sum_ms or result.latency_max_ms))
                or (result.requests > 0 and result.latency_sum_ms < result.latency_max_ms)
                or result.errors > result.requests
                or result.api_requests + result.page_requests + result.asset_requests
                > result.requests
            ):
                return cls()
            result.latency_histogram = histogram
            phases = payload.get("phases") or {}
            if isinstance(phases, Mapping):
                result.phases = {
                    str(phase): LatencyAggregate.from_payload(row)
                    for phase, row in phases.items()
                    if phase in _SERVER_PHASES and isinstance(row, Mapping)
                }
        except (TypeError, ValueError, OverflowError):
            return cls()
        return result


@dataclass
class TrafficSecondBucket:
    epoch_second: int
    aggregate: TrafficAggregate = field(default_factory=TrafficAggregate)
    routes: dict[str, TrafficAggregate] = field(default_factory=dict)
    cache: dict[str, int] = field(default_factory=dict)


class PublicTrafficObserver:
    """Bounded, anonymous request telemetry for the public reader dashboard."""

    def __init__(self, *, history_root: Path | None = None,
                 background_history_restore: bool = False) -> None:
        self._lock = threading.Lock()
        self._started_monotonic = time.monotonic()
        self._started_at_utc = datetime.now(UTC)
        self._process_key = hashlib.sha256(
            f"{time.time_ns()}:{id(self)}".encode("ascii")
        ).hexdigest()[:16]
        self._seconds: deque[TrafficSecondBucket] = deque(maxlen=3_600)
        self._lifetime = TrafficAggregate()
        self._cache_lifetime: dict[str, int] = {}
        self._in_flight = 0
        self._peak_in_flight = 0
        current_minute = int(time.time()) // 60 * 60
        self._current_minute = TrafficSecondBucket(epoch_second=current_minute)
        self._history_store = (
            PublicPerformanceHistoryStore(
                history_root,
                allowed_routes={
                    *_PUBLIC_API_ROUTES,
                    *_PUBLIC_PAGE_ROUTES,
                    "靜態資源",
                    "其他／未命中",
                },
                allowed_cache_outcomes=_CACHE_OUTCOMES,
                background_restore=background_history_restore,
            )
            if history_root is not None
            else None
        )
        self._rollover_stop = threading.Event()
        self._rollover_thread: threading.Thread | None = None
        self._closed = False
        if self._history_store is not None:
            self._rollover_thread = threading.Thread(
                target=self._rollover_loop,
                name="public-traffic-minute-rollover",
                daemon=True,
            )
            self._rollover_thread.start()

    @staticmethod
    def _route(path: str) -> tuple[str, str]:
        if path in _PUBLIC_API_ROUTES:
            return path, "api"
        if path in _PUBLIC_PAGE_ROUTES:
            return path, "page"
        if path.startswith("/data-monitor/providers/") and path.endswith("/"):
            return "/data-monitor/providers/{provider}/", "page"
        if path.endswith((".css", ".js", ".ico", ".txt")):
            return "靜態資源", "asset"
        return "其他／未命中", "other"

    def _bucket_locked(self, epoch_second: int) -> TrafficSecondBucket:
        if self._seconds and self._seconds[-1].epoch_second == epoch_second:
            return self._seconds[-1]
        bucket = TrafficSecondBucket(epoch_second=epoch_second)
        self._seconds.append(bucket)
        return bucket

    def _minute_payload_locked(
        self, bucket: TrafficSecondBucket
    ) -> dict[str, Any]:
        aggregate = TrafficAggregate()
        routes: dict[str, TrafficAggregate] = {}
        cache: dict[str, int] = {}
        for second in reversed(self._seconds):
            if second.epoch_second < bucket.epoch_second:
                break
            if second.epoch_second >= bucket.epoch_second + 60:
                continue
            aggregate.merge(second.aggregate)
            for route, timing in second.routes.items():
                routes.setdefault(route, TrafficAggregate()).merge(timing)
            for outcome, count in second.cache.items():
                cache[outcome] = cache.get(outcome, 0) + count
        return {
            "schema_version": 1,
            "minute_epoch": bucket.epoch_second,
            "minute_utc": datetime.fromtimestamp(bucket.epoch_second, UTC).isoformat(),
            "process_key": self._process_key,
            "aggregate": aggregate.to_payload(),
            "routes": {
                route: aggregate.to_payload()
                for route, aggregate in sorted(routes.items())
            },
            "cache": dict(sorted(cache.items())),
        }

    def _roll_minute_locked(self, epoch_second: int) -> None:
        minute = int(epoch_second) // 60 * 60
        if minute == self._current_minute.epoch_second:
            return
        if self._history_store is not None:
            self._history_store.enqueue(
                self._minute_payload_locked(self._current_minute)
            )
        self._current_minute = TrafficSecondBucket(epoch_second=minute)

    def _rollover_loop(self) -> None:
        while not self._rollover_stop.wait(1.0):
            with self._lock:
                self._roll_minute_locked(int(time.time()))

    def request_started(self, path: str) -> bool:
        if path == "/healthz":
            return False
        with self._lock:
            self._in_flight += 1
            self._peak_in_flight = max(self._peak_in_flight, self._in_flight)
        return True

    def request_finished(
        self,
        *,
        observed: bool,
        path: str,
        status: int,
        latency_ms: float,
        response_body_bytes: int,
        phase_durations_ms: Mapping[str, float] | None = None,
    ) -> None:
        if not observed:
            return
        route, route_kind = self._route(path)
        with self._lock:
            self._roll_minute_locked(int(time.time()))
            self._in_flight = max(0, self._in_flight - 1)
            bucket = self._bucket_locked(int(time.time()))
            bucket.aggregate.record(
                latency_ms=latency_ms,
                response_body_bytes=response_body_bytes,
                status=status,
                route_kind=route_kind,
                phase_durations_ms=phase_durations_ms,
            )
            route_aggregate = bucket.routes.setdefault(route, TrafficAggregate())
            route_aggregate.record(
                latency_ms=latency_ms,
                response_body_bytes=response_body_bytes,
                status=status,
                route_kind=route_kind,
                phase_durations_ms=phase_durations_ms,
            )
            self._lifetime.record(
                latency_ms=latency_ms,
                response_body_bytes=response_body_bytes,
                status=status,
                route_kind=route_kind,
                phase_durations_ms=phase_durations_ms,
            )

    def record_cache(self, outcome: str) -> None:
        with self._lock:
            self._roll_minute_locked(int(time.time()))
            bucket = self._bucket_locked(int(time.time()))
            bucket.cache[outcome] = bucket.cache.get(outcome, 0) + 1
            self._cache_lifetime[outcome] = self._cache_lifetime.get(outcome, 0) + 1

    @staticmethod
    def _percentile(aggregate: TrafficAggregate, quantile: float) -> float | None:
        if aggregate.requests <= 0:
            return None
        target = max(1, int(aggregate.requests * quantile + 0.999999))
        cumulative = 0
        for index, count in enumerate(aggregate.latency_histogram):
            cumulative += count
            if cumulative < target:
                continue
            if index < len(_LATENCY_BUCKETS_MS):
                return round(
                    min(_LATENCY_BUCKETS_MS[index], aggregate.latency_max_ms),
                    3,
                )
            return round(aggregate.latency_max_ms, 3)
        return round(aggregate.latency_max_ms, 3)

    @staticmethod
    def _phase_percentile(
        aggregate: LatencyAggregate, quantile: float
    ) -> float | None:
        if aggregate.samples <= 0:
            return None
        target = max(1, int(aggregate.samples * quantile + 0.999999))
        cumulative = 0
        for index, count in enumerate(aggregate.latency_histogram):
            cumulative += count
            if cumulative < target:
                continue
            if index < len(_LATENCY_BUCKETS_MS):
                return round(
                    min(_LATENCY_BUCKETS_MS[index], aggregate.latency_max_ms),
                    3,
                )
            return round(aggregate.latency_max_ms, 3)
        return round(aggregate.latency_max_ms, 3)

    def _phase_payload(self, aggregate: TrafficAggregate) -> list[dict[str, Any]]:
        labels = {
            "cache_wait": "等待相同快取鍵",
            "build": "來源讀取、資料整理與序列化",
            "write": "回應 body 寫入",
            "other": "路由、headers 與其他框架成本",
        }
        rows: list[dict[str, Any]] = []
        for phase in _SERVER_PHASES:
            timing = aggregate.phases.get(phase, LatencyAggregate())
            rows.append(
                {
                    "phase": phase,
                    "label": labels[phase],
                    "samples": timing.samples,
                    "latency_average_ms": (
                        round(timing.latency_sum_ms / timing.samples, 3)
                        if timing.samples
                        else None
                    ),
                    "latency_p50_ms": self._phase_percentile(timing, 0.50),
                    "latency_p95_ms": self._phase_percentile(timing, 0.95),
                    "latency_p99_ms": self._phase_percentile(timing, 0.99),
                    "latency_max_ms": (
                        round(timing.latency_max_ms, 3)
                        if timing.samples
                        else None
                    ),
                }
            )
        return rows

    def _window_payload(
        self,
        aggregate: TrafficAggregate,
        *,
        seconds: int,
        uptime_seconds: float,
    ) -> dict[str, Any]:
        denominator = max(0.001, min(float(seconds), uptime_seconds))
        requests = aggregate.requests
        return {
            "window_seconds": seconds,
            "requests": requests,
            "requests_per_second": round(requests / denominator, 3),
            "response_body_bytes": aggregate.response_body_bytes,
            "response_body_bytes_per_second": round(
                aggregate.response_body_bytes / denominator, 3
            ),
            "latency_average_ms": (
                round(aggregate.latency_sum_ms / requests, 3) if requests else None
            ),
            "latency_p50_ms": self._percentile(aggregate, 0.50),
            "latency_p95_ms": self._percentile(aggregate, 0.95),
            "latency_p99_ms": self._percentile(aggregate, 0.99),
            "latency_max_ms": (
                round(aggregate.latency_max_ms, 3) if requests else None
            ),
            "errors": aggregate.errors,
            "error_ratio": round(aggregate.errors / requests, 6) if requests else 0.0,
            "api_requests": aggregate.api_requests,
            "page_requests": aggregate.page_requests,
            "asset_requests": aggregate.asset_requests,
        }

    def _route_payload(
        self,
        routes: Mapping[str, TrafficAggregate],
        *,
        total_requests: int,
    ) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for route, aggregate in sorted(
            routes.items(), key=lambda item: item[1].requests, reverse=True
        ):
            requests = aggregate.requests
            result.append(
                {
                    "route": route,
                    "requests": requests,
                    "share": round(requests / total_requests, 6)
                    if total_requests
                    else 0.0,
                    "latency_average_ms": (
                        round(aggregate.latency_sum_ms / requests, 3)
                        if requests
                        else None
                    ),
                    "latency_p50_ms": self._percentile(aggregate, 0.50),
                    "latency_p95_ms": self._percentile(aggregate, 0.95),
                    "latency_p99_ms": self._percentile(aggregate, 0.99),
                    "latency_max_ms": (
                        round(aggregate.latency_max_ms, 3)
                        if requests
                        else None
                    ),
                    "response_body_bytes": aggregate.response_body_bytes,
                    "errors": aggregate.errors,
                    "error_ratio": round(aggregate.errors / requests, 6)
                    if requests
                    else 0.0,
                    "phases": self._phase_payload(aggregate),
                }
            )
        return result

    @staticmethod
    def _cache_payload(outcomes: Mapping[str, int]) -> dict[str, Any]:
        hits = sum(
            int(outcomes.get(key, 0))
            for key in ("fresh_hit", "stale_hit", "coalesced_hit", "static_hit")
        )
        builds = sum(
            int(outcomes.get(key, 0))
            for key in ("build", "background_build", "static_build")
        )
        total = hits + builds
        return {
            "lookups": total,
            "hits": hits,
            "builds": builds,
            "hit_ratio": round(hits / total, 6) if total else None,
            "outcomes": dict(sorted(outcomes.items())),
        }

    def snapshot(self, *, exclude_current_request: bool = False) -> dict[str, Any]:
        now_epoch = int(time.time())
        uptime_seconds = max(0.001, time.monotonic() - self._started_monotonic)
        with self._lock:
            buckets = list(self._seconds)
            lifetime = TrafficAggregate()
            lifetime.merge(self._lifetime)
            cache_lifetime = dict(self._cache_lifetime)
            in_flight = max(
                0,
                self._in_flight - int(exclude_current_request),
            )
            peak_in_flight = self._peak_in_flight

        windows = {
            60: TrafficAggregate(),
            300: TrafficAggregate(),
            3_600: TrafficAggregate(),
        }
        route_hour: dict[str, TrafficAggregate] = {}
        cache_minute: dict[str, int] = {}
        minute_totals: dict[int, TrafficAggregate] = {}
        for bucket in buckets:
            age = now_epoch - bucket.epoch_second
            if age < 0 or age >= 3_600:
                continue
            windows[3_600].merge(bucket.aggregate)
            if age < 300:
                windows[300].merge(bucket.aggregate)
            if age < 60:
                windows[60].merge(bucket.aggregate)
                for key, value in bucket.cache.items():
                    cache_minute[key] = cache_minute.get(key, 0) + value
            for route, aggregate in bucket.routes.items():
                route_hour.setdefault(route, TrafficAggregate()).merge(aggregate)
            minute = bucket.epoch_second - bucket.epoch_second % 60
            minute_totals.setdefault(minute, TrafficAggregate()).merge(bucket.aggregate)

        trend: list[dict[str, Any]] = []
        current_minute = now_epoch - now_epoch % 60
        for offset in range(59, -1, -1):
            minute = current_minute - offset * 60
            aggregate = minute_totals.get(minute, TrafficAggregate())
            elapsed = max(1, now_epoch - minute + 1) if offset == 0 else 60
            trend.append(
                {
                    "minute_utc": datetime.fromtimestamp(minute, UTC).isoformat(),
                    "requests": aggregate.requests,
                    "requests_per_second": round(aggregate.requests / elapsed, 3),
                    "latency_p95_ms": self._percentile(aggregate, 0.95),
                    "response_body_bytes": aggregate.response_body_bytes,
                    "errors": aggregate.errors,
                }
            )

        routes = self._route_payload(
            route_hour,
            total_requests=windows[3_600].requests,
        )
        cache_payload = self._cache_payload(cache_lifetime)
        cache_payload["last_1m_outcomes"] = cache_minute
        return {
            "schema_version": 2,
            "generated_at_utc": datetime.now(UTC).isoformat(),
            "process_started_at_utc": self._started_at_utc.isoformat(),
            "uptime_seconds": round(uptime_seconds, 3),
            "read_only": True,
            "production_control_possible": False,
            "limits": {
                "global_rate_limit_enabled": False,
                "application_concurrency_limit_enabled": False,
                "request_queue_size": 1_024,
            },
            "connections": {
                "in_flight": in_flight,
                "peak_in_flight": peak_in_flight,
            },
            "lifetime": self._window_payload(
                lifetime,
                seconds=max(1, int(uptime_seconds) + 1),
                uptime_seconds=uptime_seconds,
            ),
            "windows": {
                "1m": self._window_payload(
                    windows[60], seconds=60, uptime_seconds=uptime_seconds
                ),
                "5m": self._window_payload(
                    windows[300], seconds=300, uptime_seconds=uptime_seconds
                ),
                "1h": self._window_payload(
                    windows[3_600], seconds=3_600, uptime_seconds=uptime_seconds
                ),
            },
            "cache": cache_payload,
            "route_window": "1h",
            "routes": routes,
            "server_phases": self._phase_payload(windows[3_600]),
            "history_storage": (
                self._history_store.status()
                if self._history_store is not None
                else {"enabled": False, "retention_days": 0}
            ),
            "trend": trend,
            "definitions": {
                "request": "公開閘道完成的一次 GET 或 HEAD；Caddy 健康檢查不列入。",
                "response_body_bytes": "閘道實際寫出的壓縮或未壓縮回應 body；不含 HTTP headers。",
                "latency": "公開閘道從收到請求到完成 body 寫出的 wall time。",
                "percentile": "固定延遲 histogram 的保守上界估計；最大值保留實測值。",
                "error_ratio": "HTTP 4xx 與 5xx 回應數除以完成請求數。",
                "visitor": "此記憶體計量不依 IP 或 User-Agent 分群，也不公開訪客識別；request 不等於人數。",
                "cache_hit_ratio": "伺服器 JSON 與靜態資源快取查找命中數除以命中加建置數。",
                "server_phases": "cache_wait、build、write 與 other 互不重疊；其總和近似閘道 wall time，histogram 分位數不可逐項相加。",
                "retention": "一秒桶保留最近一小時；每分鐘匿名聚合由背景執行緒非同步保存 90 天，服務停止的分鐘保留為未觀測而不是零流量。",
            },
        }

    def history_snapshot(self, range_key: str) -> dict[str, Any]:
        if range_key not in _TRAFFIC_HISTORY_RANGES:
            raise InvalidPublicRequest("unsupported traffic history range")
        range_seconds, bin_seconds = _TRAFFIC_HISTORY_RANGES[range_key]
        now_epoch = int(time.time())
        expected_minutes = max(1, range_seconds // 60)
        current_minute = now_epoch - now_epoch % 60
        since_epoch = current_minute - (expected_minutes - 1) * 60
        restore_was_in_progress = bool(
            self._history_store is not None
            and self._history_store.status().get("history_restore_in_progress")
        )
        rows = (
            self._history_store.rows_since_readonly(since_epoch)
            if self._history_store is not None
            else []
        )
        history_storage = (
            self._history_store.status()
            if self._history_store is not None
            else {"enabled": False, "retention_days": 0}
        )
        if restore_was_in_progress and not history_storage.get("history_restore_in_progress"):
            # The rows can precede the atomic index swap even if status is
            # sampled just after it. Never label that partial snapshot ready.
            history_storage = {
                **history_storage,
                "history_restore_in_progress": True,
                "health": (
                    "warming" if history_storage.get("health") == "ready"
                    else history_storage.get("health")
                ),
            }
        with self._lock:
            if self._current_minute.epoch_second >= since_epoch:
                rows.append(self._minute_payload_locked(self._current_minute))

        aggregate = TrafficAggregate()
        routes: dict[str, TrafficAggregate] = {}
        cache_outcomes: dict[str, int] = {}
        bins: dict[int, TrafficAggregate] = {}
        bin_observed_minutes: dict[int, set[int]] = {}
        observed_minutes: set[int] = set()
        process_keys: set[str] = set()
        for row in rows:
            minute = int(row.get("minute_epoch") or 0)
            if minute < since_epoch:
                continue
            row_aggregate = TrafficAggregate.from_payload(row.get("aggregate") or {})
            aggregate.merge(row_aggregate)
            minute_mask = max(0, int(row.get("observed_minute_mask") or 0))
            row_minutes = (
                {
                    minute + offset * 60
                    for offset in range(60)
                    if minute_mask & (1 << offset)
                }
                if int(row.get("rollup_seconds") or 0) == 3_600
                else {minute}
            )
            observed_minutes.update(row_minutes)
            persisted_process_keys = row.get("process_keys") or ()
            if isinstance(persisted_process_keys, (list, tuple, set)) and persisted_process_keys:
                process_keys.update(str(value) for value in persisted_process_keys)
            else:
                process_keys.add(str(row.get("process_key") or ""))
            for route, payload in (row.get("routes") or {}).items():
                if not isinstance(payload, Mapping):
                    continue
                routes.setdefault(str(route), TrafficAggregate()).merge(
                    TrafficAggregate.from_payload(payload)
                )
            for outcome, count in (row.get("cache") or {}).items():
                try:
                    cache_outcomes[str(outcome)] = (
                        cache_outcomes.get(str(outcome), 0) + max(0, int(count))
                    )
                except (TypeError, ValueError, OverflowError):
                    continue
            bin_epoch = minute - minute % bin_seconds
            bins.setdefault(bin_epoch, TrafficAggregate()).merge(row_aggregate)
            bin_observed_minutes.setdefault(bin_epoch, set()).update(row_minutes)

        first_bin = (since_epoch // bin_seconds) * bin_seconds
        last_bin = (now_epoch // bin_seconds) * bin_seconds
        trend: list[dict[str, Any]] = []
        for bin_epoch in range(first_bin, last_bin + 1, bin_seconds):
            row_aggregate = bins.get(bin_epoch, TrafficAggregate())
            trend.append(
                {
                    "bucket_start_utc": datetime.fromtimestamp(
                        bin_epoch, UTC
                    ).isoformat(),
                    "bucket_seconds": bin_seconds,
                    "observed_minutes": len(
                        bin_observed_minutes.get(bin_epoch, set())
                    ),
                    "requests": row_aggregate.requests,
                    "requests_per_second": (
                        round(
                            row_aggregate.requests
                            / (
                                len(bin_observed_minutes.get(bin_epoch, set()))
                                * 60
                            ),
                            6,
                        )
                        if bin_observed_minutes.get(bin_epoch)
                        else None
                    ),
                    "latency_p50_ms": self._percentile(row_aggregate, 0.50),
                    "latency_p95_ms": self._percentile(row_aggregate, 0.95),
                    "latency_p99_ms": self._percentile(row_aggregate, 0.99),
                    "response_body_bytes": row_aggregate.response_body_bytes,
                    "errors": row_aggregate.errors,
                }
            )

        return {
            "schema_version": 1,
            "generated_at_utc": datetime.now(UTC).isoformat(),
            "range": range_key,
            "range_seconds": range_seconds,
            "bucket_seconds": bin_seconds,
            "read_only": True,
            "production_control_possible": False,
            "summary": self._window_payload(
                aggregate,
                seconds=range_seconds,
                uptime_seconds=float(range_seconds),
            ),
            "coverage": {
                "observed_minutes": len(observed_minutes),
                "expected_minutes": expected_minutes,
                "ratio": round(len(observed_minutes) / expected_minutes, 6),
                "first_observed_minute_utc": (
                    datetime.fromtimestamp(min(observed_minutes), UTC).isoformat()
                    if observed_minutes
                    else None
                ),
                "last_observed_minute_utc": (
                    datetime.fromtimestamp(max(observed_minutes), UTC).isoformat()
                    if observed_minutes
                    else None
                ),
                "process_segments": len(process_keys - {""}),
                "meaning": "有 gateway 心跳聚合的分鐘；未觀測不等於零請求。",
            },
            "cache": self._cache_payload(cache_outcomes),
            "server_phases": self._phase_payload(aggregate),
            "routes": self._route_payload(
                routes,
                total_requests=aggregate.requests,
            ),
            "trend": trend,
            "history_storage": history_storage,
            "definitions": {
                "source": "公開 gateway 的實際完成請求與每分鐘存活心跳；不含虛構或補零樣本。",
                "latency": "從 Python gateway 開始處理至 body 寫入完成；Caddy、WAN 與瀏覽器繪製另由瀏覽器測速觀察。",
                "percentile": "由固定 histogram 對實際樣本估計的保守上界；不同階段的分位數不可相加。",
                "coverage": "服務有寫出分鐘聚合的時間比例，不是網站可用率 SLA。",
                "privacy": "只保存 allowlist 路由與聚合數值；不保存 query、IP、User-Agent、Cookie、帳號或輸入內容。",
            },
        }

    def close(self) -> None:
        if self._history_store is None or self._closed:
            return
        self._closed = True
        self._rollover_stop.set()
        if self._rollover_thread is not None:
            self._rollover_thread.join(timeout=2.0)
        with self._lock:
            self._history_store.enqueue(
                self._minute_payload_locked(self._current_minute)
            )
        self._history_store.close()


def _prepared(
    body: bytes,
    *,
    content_type: str,
    cache_control: str,
    cache_deadline_epoch: float | None = None,
) -> PreparedResponse:
    digest = hashlib.sha256(body).hexdigest()
    # A complete 1m chart is ~15 MB before transfer.  Level 3 kept almost
    # the same wire size in the measured production payload while avoiding
    # ~180 ms of synchronous compression on each new ledger revision.
    compressed = (
        gzip.compress(body, compresslevel=3, mtime=0) if len(body) >= 1_024 else body
    )
    return PreparedResponse(
        body=body,
        gzip_body=compressed,
        content_type=content_type,
        etag=f'"sha256-{digest}"',
        gzip_etag=f'"sha256-{hashlib.sha256(compressed).hexdigest()}"',
        cache_control=cache_control,
        cache_deadline_epoch=cache_deadline_epoch,
    )


def _preferred_encoding(header: str | None, *, gzip_available: bool) -> str | None:
    """Negotiate our two representations; explicit q=0 always excludes a coding."""

    if not header:
        return "identity"
    qualities: dict[str, float] = {}
    for item in header.lower().split(","):
        coding, *parameters = item.strip().split(";")
        coding = coding.strip()
        quality = 1.0
        seen_quality = False
        for parameter in parameters:
            name, separator, value = parameter.strip().partition("=")
            if (
                name.strip() != "q"
                or not separator
                or seen_quality
                or re.fullmatch(r"(?:0(?:\.\d{0,3})?|1(?:\.0{0,3})?)", value.strip())
                is None
            ):
                quality = 0.0
                break
            seen_quality = True
            quality = float(value)
        # Repeated contradictory values are malformed; never override q=0.
        qualities[coding] = min(quality, qualities.get(coding, quality))
    gzip_quality = (
        qualities.get("gzip", qualities.get("*", 0.0)) if gzip_available else 0.0
    )
    identity_quality = qualities.get(
        "identity", 0.0 if qualities.get("*") == 0.0 else 1.0
    )
    if gzip_quality > 0 and (
        "identity" not in qualities or gzip_quality >= identity_quality
    ):
        return "gzip"
    return "identity" if identity_quality > 0 else None


def _etag_matches(header: str | None, etag: str) -> bool:
    """GET/HEAD If-None-Match uses weak comparison, including lists and *."""

    if not header:
        return False
    if header.strip() == "*":
        return True
    return any(
        token.removeprefix("W/") == etag
        for token in re.findall(r'(?:W/)?"[^"\r\n]*"', header)
    )


def _response_json(response: PreparedResponse) -> dict[str, Any]:
    payload = json.loads(response.body)
    if not isinstance(payload, dict):
        raise ValueError("cached JSON root is not an object")
    return payload


def _verified_recent_shioaji_status(
    repo_root: Path,
) -> tuple[dict[str, Any], tuple[int, ...]] | None:
    """Read one recent, producer-owned public projection without broker I/O."""

    def reject_nonfinite(value: str) -> None:
        raise ValueError(f"non-finite Shioaji projection: {value}")

    path = repo_root / "artifacts/live/data_monitor/shioaji_status.json"
    try:
        with os.fdopen(
            os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)), "rb"
        ) as stream:
            before = os.fstat(stream.fileno())
            if (
                not stat_module.S_ISREG(before.st_mode)
                or not 0 < before.st_size <= MAX_SHIOAJI_SNAPSHOT_BYTES
                or before.st_uid != os.getuid()
                or before.st_mode & 0o022
            ):
                return None
            payload = json.loads(
                stream.read(MAX_SHIOAJI_SNAPSHOT_BYTES + 1),
                parse_constant=reject_nonfinite,
            )
            signature = metadata_signature(before)
            if metadata_signature(os.fstat(stream.fileno())) != signature:
                return None
        after = path.lstat()
        if (
            not stat_module.S_ISREG(after.st_mode)
            or metadata_signature(after) != signature
            or not isinstance(payload, dict)
            or payload.get("dashboard_schema_version") != 5
            or payload.get("read_only") is not True
            or payload.get("simulation_only") is not True
            or payload.get("production_order_possible") is not False
            or not isinstance(payload.get("health"), str)
            or not isinstance(payload.get("pipelines"), list)
        ):
            return None
        generated = datetime.fromisoformat(
            str(payload.get("generated_at_utc") or "").replace("Z", "+00:00")
        )
        if generated.tzinfo is None:
            return None
        age = (datetime.now(UTC) - generated.astimezone(UTC)).total_seconds()
        if not 0 <= age <= MAX_SHIOAJI_SNAPSHOT_AGE_SECONDS:
            return None
        return payload, signature
    except (OSError, ValueError, UnicodeError, TypeError):
        return None


def _verified_data_monitor_summary(repo_root: Path) -> dict[str, Any] | None:
    """Use the small producer projection only for its exact full snapshot."""

    def reject_nonfinite(value: str) -> None:
        raise ValueError(f"non-finite summary projection: {value}")

    root = repo_root / "artifacts/live/data_monitor"
    source = root / "public_status.json"
    sidecar = root / "public_summary.json"
    try:
        source_stat = source.stat()
        if not stat_module.S_ISREG(source_stat.st_mode):
            return None
        with os.fdopen(
            os.open(sidecar, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)), "rb"
        ) as stream:
            sidecar_stat = os.fstat(stream.fileno())
            if (
                not stat_module.S_ISREG(sidecar_stat.st_mode)
                or sidecar_stat.st_size > 2 * 1024 * 1024
                or sidecar_stat.st_uid != source_stat.st_uid
                or sidecar_stat.st_mode & 0o022
                or source_stat.st_mode & 0o022
            ):
                return None
            receipt = json.loads(
                stream.read(2 * 1024 * 1024 + 1),
                parse_constant=reject_nonfinite,
            )
            if metadata_signature(os.fstat(stream.fileno())) != metadata_signature(sidecar_stat):
                return None
        if not isinstance(receipt, dict) or receipt.get("schema_version") != 1:
            return None
        if receipt.get("read_only") is not True or receipt.get("production_control_possible") is not False:
            return None
        projection = receipt.get("projection")
        if not isinstance(projection, dict):
            return None
        if projection.get("read_only") is not True or projection.get("production_control_possible") is not False:
            return None
        if (
            not isinstance(projection.get("schema_version"), int)
            or not isinstance(projection.get("health"), str)
            or not isinstance(projection.get("summary"), dict)
        ):
            return None
        signature = metadata_signature(source_stat)
        if receipt.get("source_signature") != list(signature):
            return None
        expected_digest = receipt.get("source_sha256")
        if not isinstance(expected_digest, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_digest):
            return None
        digest = hashlib.sha256()
        with source.open("rb") as stream:
            if metadata_signature(os.fstat(stream.fileno())) != signature:
                return None
            for chunk in iter(lambda: stream.read(1 << 20), b""):
                digest.update(chunk)
            if metadata_signature(os.fstat(stream.fileno())) != signature:
                return None
        if metadata_signature(source.stat()) != signature or digest.hexdigest() != expected_digest:
            return None
        return project_data_monitor_summary(projection)
    except (OSError, ValueError, UnicodeError):
        return None


def _open_position_summary(payload: Mapping[str, Any]) -> tuple[int, int]:
    open_count = 0
    stale_count = 0
    positions = payload.get("positions")
    if isinstance(positions, list) and positions:
        for row in positions:
            if not isinstance(row, Mapping) or not row.get("signed_shares"):
                continue
            open_count += 1
            if row.get("valuation_stale"):
                stale_count += 1
    else:
        for row in payload.get("modes") or ():
            if not isinstance(row, Mapping):
                continue
            open_count += int(row.get("open_position_count") or 0)
            stale_count += int(row.get("stale_position_count") or 0)
    return open_count, stale_count


def summarize_tw_status(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Project the frequently polled TW fields without its large ledgers."""

    open_count, stale_count = _open_position_summary(payload)
    allowed = (
        "schema_version",
        "dashboard_schema_version",
        "generated_at_utc",
        "health",
        "source_age_seconds",
        "source_updated_at",
        "service_sync",
        "session_date",
        "available_session_dates",
        "simulation_only",
        "production_order_possible",
        "current_market_phase",
        "modes",
        "benchmarks",
        "record_counts",
        "execution_records",
        "session_progress",
        "preopen",
        "current_trading_universe",
    )
    summary = {key: payload[key] for key in allowed if key in payload}
    summary["open_position_count"] = open_count
    summary["stale_position_count"] = stale_count
    return summary


def build_compact_tw_overview_status(
    state_dir: Path,
    *,
    opening_gate_path: Path = DEFAULT_OPENING_GATE_PATH,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Read only the atomic engine receipt needed by the landing card.

    The complete TW status intentionally joins historical ledgers and benchmark
    curves for the detail page. Making the landing card depend on that scan
    caused a cold gateway to exceed the reverse-proxy timeout even though the
    engine already maintained a small atomic status receipt.
    """

    status_path = Path(state_dir) / "status.json"
    status = json.loads(status_path.read_text(encoding="utf-8"))
    if not isinstance(status, Mapping):
        raise ValueError("TW status receipt root is not an object")
    if status.get("simulation_only") is not True:
        raise UnsafePublicDashboardPayload("simulation_only must be true")
    if status.get("production_order_possible") is not False:
        raise UnsafePublicDashboardPayload("production_order_possible must be false")

    observed = (now or datetime.now(UTC)).astimezone(UTC)
    commit_updated_at = status.get("updated_at")
    commit_age_seconds: float | None = None
    if commit_updated_at:
        parsed = datetime.fromisoformat(str(commit_updated_at).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("TW status updated_at has no timezone")
        commit_age_seconds = max(
            0.0,
            (observed - parsed.astimezone(UTC)).total_seconds(),
        )
    sync = load_service_sync(state_dir)
    status_revision = int(status.get("state_revision") or 0)
    status_run_id = str(status.get("engine_run_id") or "")
    committed_identity_present = bool(status_revision or status_run_id)
    heartbeat_matches_commit = bool(
        sync is not None
        and status_revision > 0
        and status_revision == int(sync.get("state_revision") or 0)
        and status_run_id
        and status_run_id == str(sync.get("engine_run_id") or "")
    )
    heartbeat_at = (sync or {}).get("heartbeat_at") or (sync or {}).get("published_at")
    heartbeat_age = (
        age_seconds(heartbeat_at, now=observed) if heartbeat_matches_commit else None
    )
    source_updated_at = heartbeat_at if heartbeat_age is not None else commit_updated_at
    source_age_seconds = (
        heartbeat_age if heartbeat_age is not None else commit_age_seconds
    )

    health = str(status.get("health") or "unknown")
    if (
        source_age_seconds is None
        or source_age_seconds > DEFAULT_MAX_SOURCE_AGE_SECONDS
        or (committed_identity_present and not heartbeat_matches_commit)
    ):
        health = "stale"

    local_session_date = observed.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
    try:
        opening_gate = json.loads(Path(opening_gate_path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        opening_gate = {}
    if not isinstance(opening_gate, Mapping):
        raise ValueError("TW opening-gate receipt root is not an object")
    if (
        str(opening_gate.get("session_date") or "") == local_session_date
        and opening_gate.get("status") == "failed"
        and health not in {"stale", "critical"}
    ):
        health = "degraded"

    modes: list[dict[str, Any]] = []
    compact_operational_issue_count = 0
    raw_modes = status.get("modes")
    if isinstance(raw_modes, Mapping):
        for market, raw_mode in raw_modes.items():
            mode = raw_mode if isinstance(raw_mode, Mapping) else {}
            open_position_count = int(mode.get("open_position_count") or 0)
            stale_position_count = int(mode.get("stale_position_count") or 0)
            force_exit_failures = int(mode.get("force_exit_failures") or 0)
            unresolved_exit_count = int(mode.get("unresolved_exit_count") or 0)
            product = str(mode.get("product") or "tw_day_trade")
            requested_shares = int(mode.get("entry_requested_shares") or 0)
            filled_shares = int(mode.get("entry_filled_shares") or 0)
            entry_incomplete = (
                product != "tw_overnight"
                and requested_shares > filled_shares
                and str(mode.get("entry_fill_outcome") or "") in {"partial", "no_fill"}
            )
            if (
                stale_position_count
                or force_exit_failures
                or unresolved_exit_count
                or entry_incomplete
            ):
                compact_operational_issue_count += 1
            modes.append(
                {
                    "market": str(market),
                    "open_position_count": open_position_count,
                    "stale_position_count": stale_position_count,
                }
            )

    # ``status.json`` describes the engine's current schedule state, so a
    # closed market can legitimately be ``waiting`` while its latest execution
    # still contains a partial entry or an unflattened stale position.  The
    # detail endpoint already degrades for those facts; keep the inexpensive
    # landing-card projection consistent without loading the large ledgers.
    if compact_operational_issue_count and health not in {"stale", "critical"}:
        health = "degraded"

    return {
        "schema_version": 1,
        "generated_at_utc": observed.isoformat(timespec="seconds"),
        "health": health,
        "source_updated_at": source_updated_at,
        "source_age_seconds": (
            round(source_age_seconds, 3) if source_age_seconds is not None else None
        ),
        "source_commit_updated_at": commit_updated_at,
        "source_commit_age_seconds": (
            round(commit_age_seconds, 3) if commit_age_seconds is not None else None
        ),
        "simulation_only": True,
        "production_order_possible": False,
        "modes": modes,
        "operational_issue_modes": compact_operational_issue_count,
    }


def build_public_overview(
    taifex: Mapping[str, Any],
    tw: Mapping[str, Any],
    shioaji: Mapping[str, Any],
    openbb: Mapping[str, Any] | None = None,
    data_monitor: Mapping[str, Any] | None = None,
    traffic: Mapping[str, Any] | None = None,
    overnight: Mapping[str, Any] | None = None,
    finlab_quota: Mapping[str, Any] | None = None,
    finmind_status: Mapping[str, Any] | None = None,
    tej_status: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return only the fields required by the public landing cards."""

    tw_open, _ = _open_position_summary(tw)
    overnight = overnight if isinstance(overnight, Mapping) else {}
    overnight_open, _ = _open_position_summary(overnight)
    taifex_strategies = taifex.get("strategies")
    tw_modes = tw.get("modes")
    overnight_modes = overnight.get("modes")
    shioaji_traffic = shioaji.get("traffic")
    backfill = shioaji.get("backfill")
    pipeline_summary = shioaji.get("pipeline_summary")
    market = taifex.get("market")
    strategy_counts = taifex.get("strategy_counts")
    openbb = openbb if isinstance(openbb, Mapping) else {}
    openbb_archive = openbb.get("archive")
    openbb_archive = openbb_archive if isinstance(openbb_archive, Mapping) else {}
    data_monitor = data_monitor if isinstance(data_monitor, Mapping) else {}
    data_summary = data_monitor.get("summary")
    data_summary = data_summary if isinstance(data_summary, Mapping) else {}
    finlab_acquisition = data_monitor.get("finlab_acquisition")
    finlab_acquisition = finlab_acquisition if isinstance(finlab_acquisition, Mapping) else {}
    finlab_quota = finlab_quota if isinstance(finlab_quota, Mapping) else {}
    finmind_status = finmind_status if isinstance(finmind_status, Mapping) else {}
    tej_status = tej_status if isinstance(tej_status, Mapping) else {}
    tej_catalog = tej_status.get("catalog") if isinstance(tej_status.get("catalog"), Mapping) else {}
    tej_workload = tej_status.get("workload") if isinstance(tej_status.get("workload"), Mapping) else {}
    finmind_acquisition = finmind_status.get("acquisition")
    finmind_acquisition = finmind_acquisition if isinstance(finmind_acquisition, Mapping) else {}
    finmind_quota = finmind_status.get("quota")
    finmind_quota = finmind_quota if isinstance(finmind_quota, Mapping) else {}
    shioaji_traffic = shioaji_traffic if isinstance(shioaji_traffic, Mapping) else {}
    traffic = traffic if isinstance(traffic, Mapping) else {}
    traffic_windows = traffic.get("windows")
    traffic_windows = traffic_windows if isinstance(traffic_windows, Mapping) else {}
    traffic_minute = traffic_windows.get("1m")
    traffic_minute = traffic_minute if isinstance(traffic_minute, Mapping) else {}
    traffic_connections = traffic.get("connections")
    traffic_connections = (
        traffic_connections if isinstance(traffic_connections, Mapping) else {}
    )
    return {
        "schema_version": 1,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "taifex": {
            "health": taifex.get("health"),
            "source_age_seconds": taifex.get("source_age_seconds"),
            "live_strategies": (
                strategy_counts.get("live_ideal")
                if isinstance(strategy_counts, Mapping)
                else len(taifex_strategies)
                if isinstance(taifex_strategies, list)
                else 0
            ),
            "book_coverage_ratio": (
                market.get("book_coverage_ratio")
                if isinstance(market, Mapping)
                else None
            ),
        },
        "tw": {
            "health": tw.get("health"),
            "source_age_seconds": tw.get("source_age_seconds"),
            "modes": len(tw_modes) if isinstance(tw_modes, list) else 0,
            "open_positions": tw_open,
        },
        "overnight": {
            "health": overnight.get("health"),
            "source_age_seconds": overnight.get("source_age_seconds"),
            "modes": (len(overnight_modes) if isinstance(overnight_modes, list) else 0),
            "open_positions": overnight_open,
        },
        "shioaji": {
            "health": shioaji.get("health"),
            "source_age_seconds": shioaji.get("source_age_seconds"),
            "traffic_used_ratio": (shioaji_traffic.get("used_ratio")),
            "safe_remaining_bytes": (shioaji_traffic.get("safe_remaining_bytes")),
            "completed_contracts": (
                backfill.get("completed_contracts")
                if isinstance(backfill, Mapping)
                else 0
            ),
            "inventory_contracts": (
                backfill.get("inventory_contracts")
                if isinstance(backfill, Mapping)
                else 0
            ),
            "progress_ratio": (
                backfill.get("progress_ratio")
                if isinstance(backfill, Mapping)
                else None
            ),
            "pipeline_total": (
                pipeline_summary.get("total")
                if isinstance(pipeline_summary, Mapping)
                else 0
            ),
        },
        "openbb": {
            "health": openbb.get("health"),
            "snapshot_state": openbb.get("snapshot_state"),
            "source_age_seconds": openbb.get("source_age_seconds"),
            "completion_percent": openbb_archive.get("completion_percent"),
            "accepted_tasks": openbb_archive.get("accepted_tasks", 0),
            "total_tasks": openbb_archive.get("total_tasks", 0),
            "success_rows": openbb_archive.get("success_rows", 0),
        },
        "finlab": {
            "state": finlab_acquisition.get("state"),
            "downloaded": finlab_acquisition.get("downloaded"),
            "catalog_total": finlab_acquisition.get("catalog_total"),
            "used_mb": finlab_quota.get("used_mb"),
            "limit_mb": finlab_quota.get("limit_mb"),
            "quota_observed_at_utc": finlab_quota.get("observed_at_utc"),
        },
        "finmind": {
            "health": finmind_status.get("health"),
            "complete": finmind_acquisition.get("complete_session_day_tasks"),
            "total": finmind_acquisition.get("total_session_day_tasks"),
            "observed_requests_60m": finmind_quota.get("observed_requests_60m"),
            "official_requests_per_hour": finmind_quota.get("official_requests_per_hour"),
            "quota_state": finmind_quota.get("state"),
        },
        "tej": {
            "state": tej_status.get("state"), "tables": tej_catalog.get("tables"),
            "fields": tej_catalog.get("fields"), "exported_rows": tej_workload.get("exported_rows"),
            "catalog_scan_complete": tej_catalog.get("catalog_scan_complete"),
        },
        "data_monitor": {
            "health": data_monitor.get("health"),
            "registered_items": data_summary.get("registered_items", 0),
            "healthy_or_progressing": data_summary.get("healthy_or_progressing", 0),
            "attention_required": data_summary.get("attention_required", 0),
            "source_level_ratio": data_summary.get("source_level_ratio"),
        },
        "traffic": {
            "requests_1m": traffic_minute.get("requests", 0),
            "requests_per_second_1m": traffic_minute.get("requests_per_second", 0),
            "latency_p95_ms_1m": traffic_minute.get("latency_p95_ms"),
            "in_flight": traffic_connections.get("in_flight", 0),
            "peak_in_flight": traffic_connections.get("peak_in_flight", 0),
        },
    }


class PublicDashboardServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1_024
    allow_reuse_address = True

    def __init__(
        self,
        address: tuple[str, int],
        *,
        public_static_root: Path,
        taifex_static_root: Path,
        tw_static_root: Path,
        shioaji_static_root: Path,
        finlab_static_root: Path | None = None,
        finmind_static_root: Path | None = None,
        news_static_root: Path | None = None,
        tej_static_root: Path | None = None,
        openbb_static_root: Path,
        data_monitor_static_root: Path,
        traffic_static_root: Path,
        repo_root: Path,
        taifex_upstream: str,
        tw_upstream: str,
        overnight_static_root: Path | None = None,
        traffic_history_root: Path | None = None,
        audience: str = "public",
        traffic_observer: PublicTrafficObserver | None = None,
        verified_code_version: str | None = None,
        verified_ui_root: Path | None = None,
        verified_ui_version: str | None = None,
    ) -> None:
        if audience not in {"public", "member", "owner"}:
            raise ValueError("unknown dashboard audience")
        if audience != "public" and address[0] not in {"127.0.0.1", "::1", "localhost"}:
            raise ValueError("authenticated dashboard listener must be loopback-only")
        self.audience = audience
        if verified_code_version is not None and not re.fullmatch(r"[0-9a-f]{64}", verified_code_version):
            raise ValueError("invalid verified website source identity")
        self.verified_code_version = verified_code_version
        if verified_ui_version is not None and not re.fullmatch(r"[0-9a-f]{64}",verified_ui_version):
            raise ValueError("invalid verified UI identity")
        self.verified_ui_version = verified_ui_version
        self._notification_epoch = hashlib.sha256(f'{os.getpid()}:{time.monotonic_ns()}'.encode()).hexdigest()[:16]
        self.is_owner = audience == "owner"
        self.can_view_all_pages = audience != "public"
        super().__init__(address, PublicDashboardHandler)
        self.public_static_root = Path(public_static_root)
        self.taifex_static_root = Path(taifex_static_root)
        self.tw_static_root = Path(tw_static_root)
        self.overnight_static_root = Path(overnight_static_root or tw_static_root)
        self.verified_ui_root = verified_ui_root
        if verified_ui_root is not None:
            same_ui = self.overnight_static_root.resolve() == self.tw_static_root.resolve()
            self.tw_static_root = verified_ui_root / "services/tw_day_trade_dashboard"
            if same_ui:
                self.overnight_static_root = self.tw_static_root
        self.shioaji_static_root = Path(shioaji_static_root)
        self.finlab_static_root = Path(finlab_static_root or repo_root / "services/finlab_dashboard")
        self.finmind_static_root = Path(finmind_static_root or repo_root / "services/finmind_dashboard")
        self.news_static_root = Path(news_static_root or repo_root / "services/news_dashboard")
        self.tej_static_root = Path(tej_static_root or repo_root / "services/tej_dashboard")
        self.openbb_static_root = Path(openbb_static_root)
        self.data_monitor_static_root = Path(data_monitor_static_root)
        self.traffic_static_root = Path(traffic_static_root)
        self.repo_root = Path(repo_root)
        self.public_quote_source = OfficialDailyQuoteSource(self.repo_root / "data_tw_public")
        self.taifex_upstream = str(taifex_upstream).rstrip("/")
        self.tw_upstream = str(tw_upstream).rstrip("/")
        self._owns_traffic_observer = traffic_observer is None
        self.traffic_observer = traffic_observer or PublicTrafficObserver(
            history_root=traffic_history_root, background_history_restore=True,
        )
        self.request_metrics = threading.local()
        self._cache: dict[str, CacheEntry] = {}
        self._cache_bytes = 0
        self._cache_lock = threading.Lock()
        # Builders and waiters hold strong references. A lock disappears only
        # after its last user, independently of success, failure or LRU eviction.
        self._cache_key_locks: WeakValueDictionary[str, threading.Lock] = (
            WeakValueDictionary()
        )
        self._refreshing: set[str] = set()
        # Revision keys change while the *query* stays the same. Keep a single
        # consumer and one latest pending request per exact query/date, rather
        # than starting a history/snapshot scan for every intermediate key.
        self._revision_active: dict[str, str] = {}
        self._revision_pending: dict[str, RevisionBuildJob] = {}
        self._revision_cold: dict[tuple[str, str], Future[PreparedResponse]] = {}
        self._revision_scope_locks: WeakValueDictionary[str, threading.Lock] = WeakValueDictionary()
        self._static_cache: dict[Path, StaticCacheEntry] = {}
        self._static_cache_lock = threading.Lock()
        self._feature_page_lock = threading.Lock()
        self._feature_page_index: tuple[Path, tuple[int, ...], FeaturePageIndex] | None = None
        self._feature_page_preview: tuple[Path, tuple[int, ...], Mapping[str, Any]] | None = None
        self._feature_source_pages: tuple[
            Path, tuple[int, ...], Mapping[str, list[Mapping[str, Any]]], Mapping[str, Any],
        ] | None = None
        bot = self.repo_root / "artifacts/discord_bot"
        self.update_hub = DashboardUpdateHub(
            {
                topic: (
                    self.repo_root / f"artifacts/live/{directory}/service_sync.json",
                    self.repo_root / "artifacts/live" / directory / SERVICE_SYNC_DURABLE_ACK_FILENAME,
                    self.repo_root / f"artifacts/live/{directory}/status.json",
                    benchmark_projection_head_path(
                        self.repo_root / f"artifacts/live/{directory}"
                    ),
                    *((carried_valuation_view.head_path(self.repo_root / f"artifacts/live/{directory}"),)
                      if topic == "tw" else ()),
                    bot / "service_status.json",
                    bot / "preopen_readiness.json",
                )
                for topic, directory in (
                    ("tw", "tw_day_trade_simulation"),
                    ("overnight", "tw_overnight_simulation"),
                )
            },
            metadata_only_paths={
                self.repo_root / "artifacts/live" / directory / filename
                for directory in (
                    "tw_day_trade_simulation",
                    "tw_overnight_simulation",
                )
                for filename in (
                    "marks.jsonl",
                    "benchmark_marks.jsonl",
                    "benchmark_history.json",
                )
            } | set(self.public_quote_source.paths),
            fast_reconcile_topics={"tw-notices"},
        )
        self.update_hub.set_paths('tw-notices', (
            self.repo_root/'services/discord_bot/markets',
            self.repo_root/'artifacts/live/tw_day_trade_simulation/service_sync.json',
            self.repo_root/'artifacts/live/tw_day_trade_simulation'/SERVICE_SYNC_DURABLE_ACK_FILENAME,
        ))
        for topic, directory in (
            ("tw", "tw_day_trade_simulation"),
            ("overnight", "tw_overnight_simulation"),
        ):
            state_root = self.repo_root / "artifacts/live" / directory
            # Marks and benchmarks can change without an engine commit.
            self.update_hub.paths[topic] = (
                *self.update_hub.paths[topic],
                state_root / "marks.jsonl",
                state_root / "benchmark_marks.jsonl",
                state_root / "benchmark_history.json",
            )
        overnight_root = self.repo_root / "artifacts/live/tw_overnight_simulation"
        self.update_hub.paths["overnight"] = (
            *self.update_hub.paths["overnight"],
            overnight_root / "overnight_history.json",
            overnight_root / "overnight_signal_history.parquet",
            overnight_root / "overnight_event_history.parquet",
        )
        for topic in ("tw", "overnight"):
            self.update_hub.paths[topic] += self.public_quote_source.paths

    def server_close(self) -> None:
        self.update_hub.close()
        if self._owns_traffic_observer:
            self.traffic_observer.close()
        super().server_close()

    def _cache_observation(self, kind: str) -> None:
        self.traffic_observer.record_cache(kind)
        metrics = getattr(self.request_metrics, "current", None)
        if metrics is not None:
            metrics["cache"].add(kind)

    def _measured_build(
        self, builder: Callable[[], PreparedResponse]
    ) -> PreparedResponse:
        metrics = getattr(self.request_metrics, "current", None)
        if metrics is None:
            return builder()
        outer = metrics["depth"] == 0
        metrics["depth"] += 1
        started = time.perf_counter()
        try:
            return builder()
        finally:
            metrics["depth"] -= 1
            if outer:
                metrics["build_ms"] += (time.perf_counter() - started) * 1000

    def tw_execution_notification(self) -> PreparedResponse:
        from stockagent.live.tw_day_trade_notifications import build_notification

        def history_revision(engine_generation, markets):
            try:
                return self._tw_history_revision(engine_generation, markets)
            except (PaperReadChanged, DashboardSnapshotChanged, PaperJournalProjectionChanged):
                # A hint can omit valuation history until the next coherent
                # read set. It cannot suppress a genuinely published signal
                # or pretend the moving ledger has a new validated history.
                return None

        payload, paths = build_notification(self.repo_root, history_revision=history_revision)
        self.update_hub.set_paths('tw-notices', paths)
        payload.update(server_generation=self._notification_epoch,
            observed_monotonic_ms=time.monotonic_ns() // 1_000_000)
        return _prepared((json.dumps(payload,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode(),
            content_type='application/json; charset=utf-8',cache_control='no-store')

    def content_token(self, topic: str = "tw", *, history_only: bool = False) -> str:
        response = self.tw_revision() if topic == "tw" else self.overnight_revision()
        revision_payload = _response_json(response)
        revision = str(
            (revision_payload.get("history_revision") if history_only else None)
            or revision_payload.get("revision_token")
            or "missing"
        )
        directory = (
            "tw_day_trade_simulation" if topic == "tw" else "tw_overnight_simulation"
        )
        projection_head = benchmark_projection_head_path(
            self.repo_root / f"artifacts/live/{directory}"
        )
        try:
            stat = projection_head.stat()
            projection_revision = f"{stat.st_size}:{stat.st_mtime_ns}"
        except FileNotFoundError:
            projection_revision = "none"
        return f"{revision}:{projection_revision}"

    def cached_static(
        self,
        target: Path,
        *,
        content_type: str,
        cache_control: str,
        _retries: int = 2,
    ) -> PreparedResponse:
        """Reuse immutable bytes until metadata changes, including atomic swaps."""

        def published(path):
            pinned = getattr(self, "verified_ui_root", None)
            if pinned is not None and path.is_relative_to(self.public_static_root):
                member = path.relative_to(self.public_static_root).as_posix()
                if member in TW_SHARED_ASSETS:
                    return pinned / "services/public_dashboards" / member
            return path
        target = published(target)
        is_html = content_type.startswith("text/html")
        core_target = published(self.public_static_root / "dashboard-core.js")
        tw_shell = is_html and target.parent in (self.tw_static_root, self.overnight_static_root)

        def signature_now(dependencies=()) -> tuple[int, ...]:
            signature = metadata_signature(target.stat())
            if is_html and core_target not in dependencies:
                # The projected page embeds this dependency's URL. Updating
                # only the shared JS must invalidate every cached page shell.
                signature += metadata_signature(core_target.stat())
            return signature + tuple(part for path in dependencies for part in metadata_signature(path.stat()))

        with self._static_cache_lock:
            cached = self._static_cache.get(target)
        if cached is not None and cached.signature == signature_now(cached.dependencies):
            self._cache_observation("static_hit")
            return cached.response
        initial = signature_now()
        dependencies = ()
        signature = initial
        body = target.read_bytes()
        if is_html:
            core = self.cached_static(
                core_target, content_type="text/javascript; charset=utf-8",
                cache_control="public, max-age=31536000, immutable",
            )
            core_version = "core-" + core.etag.removeprefix('"sha256-').removesuffix('"')
            body = project_html(body, audience=self.audience, core_version=core_version,
                                stock_research=target.parent == self.tw_static_root)
            if tw_shell:
                prefix = "/tw-day-trade/" if target.parent == self.tw_static_root else "/tw-overnight/"
                _, keys = tw_shell_assets(body, prefix)
                paths = {k:published((target.parent if k[0] == "local" else self.public_static_root) / k[1]) for k in keys}
                dependencies = tuple(paths.values())
                signature = signature_now(dependencies)
                def version(group, name):
                    asset = paths[group, name]
                    response = self.cached_static(asset, content_type=("text/css; charset=utf-8" if name.endswith(".css")
                        else "text/javascript; charset=utf-8"), cache_control=IMMUTABLE_ASSET_CACHE_CONTROL)
                    return tw_asset_version(name, response.etag)
                body, _ = tw_shell_assets(body, prefix, version)
                ui_version = getattr(self,"verified_ui_version",None)
                if ui_version:
                    meta = f'<meta name="stockagent-ui-version" content="{ui_version}">'.encode("ascii")
                    body = body.replace(b"</head>",meta+b"\n</head>",1)
        response = _prepared(
            body,
            content_type=content_type,
            cache_control=cache_control,
        )
        if signature_now() != initial or signature_now(dependencies) != signature:
            if _retries:
                return self.cached_static(target, content_type=content_type, cache_control=cache_control,
                                          _retries=_retries-1)
            raise DashboardSnapshotChanged("static source changed during projection")
        with self._static_cache_lock:
            self._static_cache[target] = StaticCacheEntry(signature, response, dependencies)
        self._cache_observation("static_build")
        return response

    def _store_cached_response(
        self,
        cache_key: str,
        response: PreparedResponse,
        ttl_seconds: float,
        stale_grace_seconds: float | None = None,
    ) -> None:
        observed = time.monotonic()
        stale_grace = (
            max(15.0, float(ttl_seconds) * 3.0)
            if stale_grace_seconds is None
            else max(0.0, float(stale_grace_seconds))
        )
        if response.cache_deadline_epoch is not None:
            # A cached projection cannot extend its physical observation's
            # validity, even when the status heartbeat itself is newer.
            ttl_seconds = min(float(ttl_seconds), max(0.0, response.cache_deadline_epoch - time.time()))
            stale_grace = 0.0
        with self._cache_lock:
            feature_prefix='data-monitor-features:'
            if cache_key.startswith(feature_prefix) and cache_key!=feature_prefix+'missing':
                # This endpoint exposes the current source only. Retire bodies
                # for unreachable generations, rather than accumulating full
                # exports until the generic capacity policy evicts them.
                try:
                    current=feature_prefix+str(metadata_signature(
                        (self.repo_root/'artifacts/live/data_monitor/feature_inventory.json').stat()))
                except OSError:
                    return
                if cache_key!=current:
                    return  # A late old builder cannot displace the current view.
                for key in tuple(self._cache):
                    if key.startswith(feature_prefix) and key!=cache_key:
                        expired=self._cache.pop(key)
                        self._cache_bytes-=expired.response.resident_bytes
            if cache_key.startswith("news-status:"):
                # News heartbeats create a new file generation every few
                # seconds. Retain one sanitized snapshot, not hundreds of
                # obsolete full-source inventories. Other routes are untouched.
                for key in tuple(self._cache):
                    if key.startswith("news-status:") and key != cache_key:
                        expired = self._cache.pop(key)
                        self._cache_bytes -= expired.response.resident_bytes
            if cache_key.startswith("training-final-folds:"):
                from stockagent.live.training_final_folds import final_fold_version

                if cache_key != f"training-final-folds:{final_fold_version()}":
                    return  # A previous index generation finished after a new one was published.
                for key in tuple(self._cache):
                    if key.startswith("training-final-folds:") and key != cache_key:
                        expired = self._cache.pop(key)
                        self._cache_bytes -= expired.response.resident_bytes
            previous = self._cache.pop(cache_key, None)
            if previous is not None:
                self._cache_bytes -= previous.response.resident_bytes
            if response.resident_bytes > MAX_CACHE_BYTES or MAX_CACHE_ENTRIES < 1:
                return  # Still return the response to its caller, without retaining it.
            self._cache[cache_key] = CacheEntry(
                expires_at=observed + float(ttl_seconds),
                stale_until=observed + float(ttl_seconds) + stale_grace,
                response=response,
                last_accessed_at=observed,
                published_at=observed,
            )
            self._cache_bytes += response.resident_bytes
            removable = sorted(
                (
                    (entry.last_accessed_at, key)
                    for key, entry in self._cache.items()
                    if key != cache_key
                )
            )
            for _, key in removable:
                if (
                    len(self._cache) <= MAX_CACHE_ENTRIES
                    and self._cache_bytes <= MAX_CACHE_BYTES
                ):
                    break
                removed = self._cache.pop(key, None)
                if removed is not None:
                    self._cache_bytes -= removed.response.resident_bytes
        # A new content revision may temporarily return the prior verified view.
        # Notify again when its replacement is committed; otherwise viewers can
        # consume the revision notification but keep that stale view for a minute.
        for topic, prefix in (("tw", "tw-status:"), ("overnight", "overnight-status:")):
            if cache_key.startswith(prefix):
                self.update_hub.publish(topic)

    def cache_residency(self) -> dict[str, int]:
        """Return bounded, non-sensitive cache capacity and occupancy metrics."""

        with self._cache_lock:
            return {
                "resident_entries": len(self._cache),
                "resident_bytes": max(0, self._cache_bytes),
                "maximum_entries": MAX_CACHE_ENTRIES,
                "maximum_resident_bytes": MAX_CACHE_BYTES,
            }

    def _background_refresh(
        self,
        *,
        cache_key: str,
        ttl_seconds: float,
        stale_grace_seconds: float | None,
        builder: Callable[[], PreparedResponse],
        key_lock: threading.Lock,
    ) -> None:
        try:
            with key_lock:
                self.traffic_observer.record_cache("background_build")
                response = builder()
                self._store_cached_response(
                    cache_key,
                    response,
                    ttl_seconds,
                    stale_grace_seconds,
                )
        except Exception as error:  # keep the last verified response on refresh errors
            with self._cache_lock:
                cached = self._cache.get(cache_key)
                if cached is not None:
                    cached.expires_at = min(
                        cached.stale_until,
                        time.monotonic() + min(2.0, max(0.5, float(ttl_seconds))),
                    )
            sys.stderr.write(
                f"public-dashboard background_refresh_failed key={cache_key} "
                f"error={type(error).__name__}\n"
            )
        finally:
            with self._cache_lock:
                self._refreshing.discard(cache_key)

    def _cached_response(
        self,
        *,
        cache_key: str,
        ttl_seconds: float,
        builder: Callable[[], PreparedResponse],
        stale_grace_seconds: float | None = None,
        refresh_in_background: bool = True,
    ) -> PreparedResponse:
        """Per-key single-flight cache with stale-while-refresh behavior."""

        start_background = False
        with self._cache_lock:
            observed = time.monotonic()
            cached = self._cache.get(cache_key)
            if cached is not None:
                cached.last_accessed_at = observed
                deadline_valid = (cached.response.cache_deadline_epoch is None
                                  or time.time() <= cached.response.cache_deadline_epoch)
                if cached.expires_at > observed and deadline_valid:
                    self._cache_observation("fresh_hit")
                    return cached.response
                key_lock = self._cache_key_locks.setdefault(cache_key, threading.Lock())
                if refresh_in_background and cached.stale_until > observed and deadline_valid:
                    if cache_key not in self._refreshing:
                        self._refreshing.add(cache_key)
                        start_background = True
                    stale_response = cached.response
                else:
                    stale_response = None
            else:
                key_lock = self._cache_key_locks.setdefault(cache_key, threading.Lock())
                stale_response = None

        if stale_response is not None:
            self._cache_observation("stale_hit")
            if start_background:
                threading.Thread(
                    target=self._background_refresh,
                    kwargs={
                        "cache_key": cache_key,
                        "ttl_seconds": ttl_seconds,
                        "stale_grace_seconds": stale_grace_seconds,
                        "builder": builder,
                        "key_lock": key_lock,
                    },
                    name=f"public-cache-{cache_key[:48]}",
                    daemon=True,
                ).start()
            return stale_response

        lock_started = time.perf_counter()
        with key_lock:
            metrics = getattr(self.request_metrics, "current", None)
            if metrics is not None:
                metrics["cache_wait_ms"] += (time.perf_counter() - lock_started) * 1000
            with self._cache_lock:
                observed = time.monotonic()
                cached = self._cache.get(cache_key)
                if (cached is not None and cached.expires_at > observed
                        and (cached.response.cache_deadline_epoch is None
                             or time.time() <= cached.response.cache_deadline_epoch)):
                    cached.last_accessed_at = observed
                    self._cache_observation("coalesced_hit")
                    return cached.response
            self._cache_observation("build")
            response = self._measured_build(builder)
            self._store_cached_response(
                cache_key,
                response,
                ttl_seconds,
                stale_grace_seconds,
            )
            return response

    def cached_local_json(
        self,
        *,
        cache_key: str,
        ttl_seconds: float,
        cache_control: str,
        builder: Callable[[], Mapping[str, Any]],
        stale_grace_seconds: float | None = None,
        refresh_in_background: bool = True,
    ) -> PreparedResponse:
        """Build and cache a local allowlisted status payload."""

        def build() -> PreparedResponse:
            payload = dict(builder())
            if self.audience == "member" and not cache_key.startswith(("tw-", "overnight-", "taifex-")):
                # Price-bearing strategy DTOs already use the canonical quote
                # policy with record context. Other full-site readers must not
                # accidentally disclose an unsanitized provider price field.
                payload = sanitize_member_dashboard_payload(payload)
            deadline = None
            if cache_key.startswith('news-status:'):
                worker = payload.get('worker')
                disk = worker.get('disk_admission') if isinstance(worker, dict) else None
                expiry = disk.get('valid_until_utc') if isinstance(disk, dict) else None
                if expiry is not None:
                    try:
                        stamp = datetime.fromisoformat(expiry)
                        if stamp.utcoffset() is None:
                            raise ValueError('timezone required')
                        deadline = stamp.timestamp()
                        if not math.isfinite(deadline):
                            raise ValueError('finite deadline required')
                    except (TypeError, ValueError, OverflowError):
                        deadline = time.time()  # Invalid deadlines cannot extend a cache entry.
            encoded = (
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                + "\n"
            ).encode("utf-8")
            response = _prepared(
                encoded,
                content_type="application/json; charset=utf-8",
                cache_control=cache_control,
                cache_deadline_epoch=deadline,
            )
            return response

        return self._cached_response(
            cache_key=cache_key,
            ttl_seconds=ttl_seconds,
            stale_grace_seconds=stale_grace_seconds,
            builder=build,
            refresh_in_background=refresh_in_background,
        )

    @staticmethod
    def _wait_for_paper_commit(root: Path, *, budget_seconds: float = 0.75) -> bool:
        """Wait only for a bounded commit fence, without acquiring a writer lock.

        Two immediate retries can both land between projection replacement and
        its final marker. Poll compact metadata instead of repeating the costly
        projection in that same window. A corrupt or perpetually moving commit
        still fails closed after the budget; this never validates payload data.
        """
        deadline = time.monotonic() + budget_seconds
        while time.monotonic() < deadline:
            try:
                with committed_paper_read_guard(root):
                    pass
                return True
            except (PaperReadChanged, PaperJournalProjectionChanged):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(0.02, remaining))
        return False

    def cached_paper_json(
        self, topic: str, *, source_token: str | None = None, builder: Callable[..., Mapping[str, Any]],
        history_only: bool = False, projection_only: bool = False,
        journal_names: tuple[str, ...] | None = None,
        history_token: Callable[[], str] | None = None, **cache_options,
    ) -> PreparedResponse:
        """One source/commit fence for every paper detail and history DTO."""
        directory = {"tw": "tw_day_trade_simulation", "overnight": "tw_overnight_simulation"}[topic]
        original_key = cache_options["cache_key"]
        if source_token is None and original_key.endswith(":"):
            # Current TW routes need only the normalized query until the
            # guarded reader captures its actual source. A preflight token
            # can race an append before retry or retention is available.
            prefix = original_key
        elif source_token and original_key.endswith(source_token):
            prefix = original_key[:-len(source_token)]
        else:
            raise ValueError("paper cache key must end with its exact source token")
        # Absorb a short writer burst only for today's bounded latest decisions,
        # projection-only positions and minute curve. Do not multiply expensive
        # historical/full-journal retries or admit mixed revisions.
        detail_prefix = next((p for p in ("tw-signals:", "tw-positions:") if prefix.startswith(p)), "")
        pageable = prefix.startswith(("tw-signals:", "tw-positions:", "tw-events:",
                                      "overnight-signals:", "overnight-positions:", "overnight-events:"))
        event_page = prefix.startswith(("tw-events:", "overnight-events:"))
        def detail_page_token(token: str) -> str:
            # The cache key includes offset/limit, but the read fence must
            # identify the same source across every page. Never expose paths,
            # clock metadata, or native commit identities in this value.
            return hashlib.sha256(f"paper_detail_page_v1:{topic}:{token}".encode()).hexdigest()

        query = parse_qs(prefix[len(detail_prefix):-1]) if detail_prefix else {}
        root = self.repo_root / "artifacts/live" / directory
        retainable = topic == "tw" and (bool(detail_prefix) or history_only and history_token is not None)
        def scope():
            return self._tw_paper_owner_scope(root, include_mode_sessions=not history_only)
        boundary = scope() if retainable else None
        # The normalized query (including filters/pagination/encoding) and
        # audience's isolated cache are part of the exact readback identity.
        certified_scope = (hashlib.sha256(repr((prefix, boundary)).encode()).hexdigest()
                           if boundary is not None else None)

        def verify_response(key, response):
            if boundary is not None:
                if scope() != boundary:
                    raise DashboardSnapshotChanged("paper readback owner scope changed")
                with self._cache_lock:
                    entry = self._cache.get(key)
                    if entry is not None and entry.response is response:
                        entry.paper_readback_scope = certified_scope
            return response

        def retain():
            if certified_scope is None or scope() != boundary:
                return None
            response = self._retained_committed_paper_view(prefix, max_age=65.0,
                                                          certified_scope=certified_scope)
            if response is not None and scope() == boundary:
                self._cache_observation("paper_history_retained" if history_only else
                                        "paper_positions_retained" if detail_prefix == "tw-positions:" else
                                        "paper_signals_retained")
                return response
            return None
        today = datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
        latest_day = (topic == "tw" and (
                (detail_prefix == "tw-signals:" and journal_names == ("signals.jsonl",)
                 and query.get("revision_scope") in (["latest"], ["all"]))
                or (detail_prefix == "tw-positions:" and projection_only))
            and query.get("start_date", query.get("date")) == [today]
            and query.get("end_date", query.get("date")) == [today])
        history_parts = prefix.split(":")
        current_history = (topic == "tw" and history_only and len(history_parts) in (7, 8)
            and history_parts[0] == "tw-history" and history_parts[2:4] == [today, today]
            and history_parts[4] == "1m")
        bounded_current_read = latest_day or current_history
        maximum_attempts = 8 if bounded_current_read else 2
        retry_deadline = time.monotonic() + 10.0 if bounded_current_read else None

        for attempt in range(maximum_attempts):
            try:
                if not history_only:
                    from stockagent.live.tw_day_trade_service_sync import (
                        captured_paper_read_guard, validate_captured_paper_read,
                        paper_journal_generations, scoped_paper_journal_generations,
                    )
                    # Detail builders do not read benchmark curves or preopen
                    # diagnostics. Their uncaptured sources are public quotes,
                    # formal history and the request-local archive read set.
                    archives_needed = True
                    auxiliary_names = ("rebuild_receipt.json", "overnight_history.json",
                                       "overnight_signal_history.parquet", "overnight_event_history.parquet")
                    if event_page:
                        from stockagent.live.paper_mode_commit import RECOGNIZED
                        auxiliary_names += (RECOGNIZED,)
                    def auxiliary(*, include_archives=True):
                        from stockagent.live.tw_day_trade_dashboard import _position_history_source_signature
                        # Cache invalidation inventory is not a consumed source.
                        # Builders still register their exact archive read set.
                        archive_signature = (tuple(item[1] for item in _position_history_source_signature(
                            root.resolve(), _record_dependency=False))
                                             if include_archives and archives_needed else ())
                        return (tuple((str(path), self.update_hub.signature(path))
                            for path in self.public_quote_source.paths),
                            archive_signature,
                            tuple((name, metadata_file_signature(root / name)) for name in auxiliary_names),
                            public_quote_display_policy().revision)
                    # These detail builders read positions from captured state,
                    # never the separately materialized positions.json file.
                    with captured_paper_read_guard(root, projection_names=("state.json", "status.json"),
                                                  reads_journals=not projection_only, journal_names=journal_names) as receipt:
                        if receipt is not None:
                            # Exact current decisions join captured positions,
                            # not archived acquisitions. Prove that scope from
                            # THIS captured state (not wall-clock "today").
                            # Historical/carry/unknown requests retain the full
                            # inventory fence and all request-local read sets.
                            from stockagent.live.tw_day_trade_service_sync import captured_paper_object
                            day = query.get("start_date", query.get("date", [""]))[0]
                            end = query.get("end_date", query.get("date", [""]))[0]
                            if (detail_prefix == "tw-signals:" and topic == "tw"
                                    and query.get("revision_scope") == ["latest"]
                                    and re.fullmatch(r"\d{4}-\d{2}-\d{2}", day or "")
                                    and day == end and not (root / "overnight_signal_history.parquet").is_file()):
                                captured = captured_paper_object(root / "state.json") or {}
                                selected = str(query.get("mode", [""])[0])
                                enabled = captured.get("enabled_markets")
                                modes = [item for market, item in (captured.get("modes") or {}).items()
                                    if (enabled is None or market in enabled)
                                    and (not selected or selected == "all" or market == selected)]
                                valid = [str(item.get("session_date") or "") for item in modes if isinstance(item, Mapping)]
                                archives_needed = not (modes and len(valid) == len(modes) and
                                    (all(value == day for value in valid) or (day == today
                                     and day in valid and all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", d) and d <= day for d in valid))))
                            before_auxiliary = auxiliary()
                            before_consumed_auxiliary = auxiliary(include_archives=False)
                            public_quote_revision = None
                            if detail_prefix == "tw-signals:":
                                public_quote_revision = (
                                    f"{self.public_quote_source.revision()}:"
                                    f"{public_quote_display_policy().revision}"
                                )
                            identity = {key: receipt.get(key) for key in (
                                "engine_run_id", "state_revision", "content_revision", "projection_generations",
                                "journal_generations", "durability_ack")}
                            token = "captured:" + hashlib.sha256(repr((identity, before_auxiliary)).encode()).hexdigest()
                            built_here = [False]
                            def captured_builder():
                                built_here[0] = True
                                payload = dict(builder())
                                if auxiliary(include_archives=False) != before_consumed_auxiliary:
                                    raise DashboardSnapshotChanged("captured paper auxiliary source changed")
                                validate_captured_paper_read()
                                payload["paper_view"] = {
                                    "contract": "durable_captured_paper_detail_v1", "as_of_committed_version": True,
                                    "engine_generation": hashlib.sha256(("public_paper_engine_v1:" + receipt["engine_run_id"]).encode()).hexdigest()[:16],
                                    "state_revision": receipt["state_revision"], "content_revision": receipt["content_revision"],
                                    "committed_at": receipt.get("published_at"),
                                }
                                if public_quote_revision is not None:
                                    if public_quote_revision != (
                                        f"{self.public_quote_source.revision()}:"
                                        f"{public_quote_display_policy().revision}"
                                    ):
                                        raise DashboardSnapshotChanged("captured paper auxiliary source changed")
                                    payload["paper_view"]["public_quote_revision"] = public_quote_revision
                                    from stockagent.live.tw_day_trade_notifications import committed_execution_revision
                                    payload["paper_view"]["execution_revision"] = committed_execution_revision(receipt)
                                if pageable:
                                    if event_page:
                                        # A heartbeat republishes state/status and its ACK but
                                        # does not change this order/fill read-set. Two pages
                                        # may share this exact material version while keeping
                                        # their individual as-of commit metadata above.
                                        event_journals = scoped_paper_journal_generations(
                                            receipt["journal_generations"], ("orders.jsonl", "fills.jsonl"))
                                        page_source = ("events", receipt["engine_run_id"], receipt["content_revision"],
                                                       tuple(sorted(event_journals.items())), before_auxiliary,
                                                       tuple(payload.get("session_dates") or ()))
                                        payload["detail_read_revision"] = detail_page_token(repr(page_source))
                                    else:
                                        payload["detail_read_revision"] = detail_page_token(token)
                                return payload
                            options = cache_options | {"cache_key": prefix + token, "refresh_in_background": False}
                            if (latest_day and journal_names == ("signals.jsonl",)
                                    and paper_journal_generations(root, names=journal_names)
                                    != scoped_paper_journal_generations(receipt["journal_generations"], journal_names)):
                                # The immutable response is coherent, but this
                                # request must revalidate its exact retained
                                # signal read-set, not skip proof on a cache hit.
                                options.update(ttl_seconds=0.0, stale_grace_seconds=0.0)
                            response = self.cached_local_json(builder=captured_builder, **options)
                            expected_auxiliary = before_consumed_auxiliary if built_here[0] else before_auxiliary
                            if auxiliary(include_archives=not built_here[0]) != expected_auxiliary:
                                raise DashboardSnapshotChanged("captured paper auxiliary source changed")
                    if receipt is not None:
                        # The guard's EXIT also validates all sources. A body
                        # encoded just before a failed exit is not a fallback.
                        return verify_response(options["cache_key"], response)
            except (PaperReadChanged, DashboardSnapshotChanged, PaperJournalProjectionChanged) as error:
                # Classify only our fixed consistency errors. Never log a
                # provider message, pathname or record through this channel.
                reasons = {
                    "captured paper journals changed": "journals_changed",
                    "captured paper owner changed": "owner_changed",
                    "captured paper projection disappeared": "projection_missing",
                    "captured paper projection rewritten in place": "projection_rewritten",
                    "captured paper auxiliary source changed": "auxiliary_changed",
                    "projection differs from captured commit": "capture_race",
                    "durable captured snapshot is unavailable": "capture_unavailable",
                    "journal differs before committed tail capture": "tail_capture_race",
                    "journal changed during committed tail capture": "tail_copy_race",
                    "copied paper journal read-set was rewritten": "tail_rewritten",
                    "journal head changed during read": "journal_head_race",
                    "paper journal projection changed outside accepted lineage": "journal_projection_race",
                }
                reason = reasons.get(str(error), "dependency_changed" if str(error).startswith(
                    "captured paper dependency changed") else "consistency_changed")
                self._cache_observation("paper_view_" + reason)
                sys.stderr.write("public-dashboard paper_view_changed "
                    f"topic={topic} attempt={attempt + 1} reason={reason}\n")
                previous = retain()
                if previous is not None:
                    return previous
                if attempt + 1 >= maximum_attempts or (retry_deadline is not None and time.monotonic() >= retry_deadline):
                    raise
                self._cache_observation("paper_view_commit_retry")
                if retry_deadline is None:
                    self._wait_for_paper_commit(self.repo_root / "artifacts/live" / directory)
                else:
                    wait_budget = min(0.75, max(0.0, retry_deadline - time.monotonic()))
                    self._wait_for_paper_commit(self.repo_root / "artifacts/live" / directory, budget_seconds=wait_budget)
                continue
            # A queued read may already be obsolete. Bind the cache key to
            # admission, not to the source from before waiting for its scope.
            revision = history_token or (lambda: self.content_token(topic, history_only=history_only))
            def checked(expected):
                if history_token is not None:
                    from stockagent.live.tw_day_trade_service_sync import committed_tw_curve_read_guard
                    read_guard, guard_options = committed_tw_curve_read_guard, {}
                else:
                    read_guard = committed_paper_history_read_guard if history_only else committed_paper_read_guard
                    guard_options = {"captured_commit_as_of": True} if history_only else {}
                with read_guard(self.repo_root / "artifacts/live" / directory, **guard_options) as history_state:
                    if revision() != expected:
                        raise DashboardSnapshotChanged("paper query was superseded before admission")
                    payload = builder(history_state) if history_only else builder()
                    if revision() != expected:
                        raise DashboardSnapshotChanged("paper query source changed during construction")
                    if history_only and topic == "tw":
                        admitted = expected.split(":", 1)[0]
                        if re.fullmatch(r"[a-f0-9]{16}", admitted):
                            # This is the admitted history version, not a
                            # requested ID or a receipt sampled after the read.
                            return dict(payload, history_revision=admitted)
                    if pageable:
                        return dict(payload, detail_read_revision=detail_page_token(f"checked:{expected}"))
                    return payload

            try:
                observed_token = revision()
                admitted_key = prefix + observed_token
                response = self.cached_local_json(builder=lambda: checked(observed_token),
                    **(cache_options | {"cache_key": admitted_key, "refresh_in_background": False}))
                return verify_response(admitted_key, response)
            except (PaperReadChanged, DashboardSnapshotChanged, PaperJournalProjectionChanged):
                previous = retain()
                if previous is not None:
                    return previous
                if attempt + 1 >= maximum_attempts or (retry_deadline is not None and time.monotonic() >= retry_deadline):
                    raise
                self._cache_observation("paper_view_commit_retry")
                if history_token is not None:
                    time.sleep(min(.04 * (attempt + 1), .15))
                elif retry_deadline is None:
                    self._wait_for_paper_commit(root)
                else:
                    self._wait_for_paper_commit(root,
                        budget_seconds=min(0.75, max(0.0, retry_deadline - time.monotonic())))
        raise AssertionError("bounded paper view retry exhausted")

    def cached_json(
        self,
        *,
        cache_key: str,
        upstream_url: str,
        ttl_seconds: float,
        cache_control: str,
        sanitizer: Callable[[Mapping[str, Any]], dict[str, Any]],
        stale_grace_seconds: float | None = None,
    ) -> PreparedResponse:
        def build() -> PreparedResponse:
            request = _OPENER.open(upstream_url, timeout=15.0)
            try:
                raw = request.read(MAX_UPSTREAM_BYTES + 1)
            finally:
                request.close()
            if len(raw) > MAX_UPSTREAM_BYTES:
                raise ValueError("upstream payload exceeds public size limit")
            payload = json.loads(raw)
            if not isinstance(payload, Mapping):
                raise ValueError("upstream JSON root is not an object")
            public_payload = (sanitizer(payload, private_prices=self.is_owner)
                              if sanitizer in {sanitize_taifex_status, sanitize_taifex_history}
                              else sanitizer(payload))
            encoded = (
                json.dumps(
                    public_payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                + "\n"
            ).encode("utf-8")
            response = _prepared(
                encoded,
                content_type="application/json; charset=utf-8",
                cache_control=cache_control,
            )
            return response

        return self._cached_response(
            cache_key=cache_key,
            ttl_seconds=ttl_seconds,
            stale_grace_seconds=stale_grace_seconds,
            builder=build,
        )

    def _revision_stale_or_build(
        self,
        *,
        cache_prefix: str,
        cache_key: str,
        revision_token: str,
        builder: Callable[[], PreparedResponse],
    ) -> PreparedResponse:
        """Serve a verified view while one query-scoped consumer catches up.

        Revision-bearing keys preserve immediate source invalidation, but a
        large immutable projection should not turn that invalidation into a
        blank page for every viewer.  The prior response is reused only for the
        exact query prefix and only inside its bounded stale window.
        """

        start_refresh = False
        coalesced = False
        first_job: RevisionBuildJob | None = None
        fallback: PreparedResponse | None = None
        cold_future: Future[PreparedResponse] | None = None
        cold_leader = False
        cold_key = (cache_prefix, cache_key)
        with self._cache_lock:
            observed = time.monotonic()
            cached = self._cache.get(cache_key)
            if cached is not None and cached.expires_at > observed:
                cached.last_accessed_at = observed
                self._cache_observation("fresh_hit")
                return cached.response
            scope_lock = self._revision_scope_locks.setdefault(cache_prefix, threading.Lock())
            candidates = [
                entry
                for key, entry in self._cache.items()
                if key.startswith(cache_prefix) and entry.stale_until > observed
            ]
            if candidates:
                # Accessing an older key must not make it the preferred view.
                # Publication order, rather than access order, controls age.
                latest = max(candidates, key=lambda entry: entry.published_at)
                latest.last_accessed_at = observed
                fallback = latest.response
                if cache_prefix not in self._revision_active:
                    self._revision_active[cache_prefix] = cache_key
                    first_job = RevisionBuildJob(cache_key, revision_token, builder, observed, observed)
                    start_refresh = True
                elif self._revision_active[cache_prefix] != cache_key:
                    pending = self._revision_pending.get(cache_prefix)
                    if pending is None or pending.cache_key != cache_key:
                        self._revision_pending[cache_prefix] = RevisionBuildJob(
                            cache_key, revision_token, builder,
                            pending.first_requested_at if pending else observed, observed,
                            pending.superseded_pending_requests + 1 if pending else 0)
                    coalesced = True
            else:
                cold_future = self._revision_cold.get(cold_key)
                if cold_future is None:
                    cold_future = Future()
                    self._revision_cold[cold_key] = cold_future
                    cold_leader = True
        if fallback is None:
            # Cold/expired views may not use a stale body. They still share
            # the same query lock with the background consumer; different
            # dates/routes remain independent (no global concurrency limit).
            # Identical concurrent callers also share the same success OR
            # failure; a failed scan must not be repeated serially by every
            # waiting HTTP thread. A later request remains free to retry.
            assert cold_future is not None
            if not cold_leader:
                self._cache_observation("revision_cold_coalesced")
                return cold_future.result()
            try:
                with scope_lock:
                    response = builder()
                cold_future.set_result(response)
                return response
            except BaseException as error:
                cold_future.set_exception(error)
                raise
            finally:
                with self._cache_lock:
                    if self._revision_cold.get(cold_key) is cold_future:
                        self._revision_cold.pop(cold_key, None)

        self._cache_observation("revision_stale_hit")
        if coalesced:
            self._cache_observation("revision_coalesced")
        if start_refresh:
            assert first_job is not None

            def refresh_revision() -> None:
                job = first_job
                while True:
                    admitted_at = time.monotonic()
                    build_started = admitted_at
                    error_detail = None
                    try:
                        with scope_lock:
                            build_started = time.monotonic()
                            self._cache_observation("revision_build")
                            job.builder()
                    except Exception as error:
                        self._cache_observation("revision_refresh_failed")
                        # Private diagnostic only, never a public response.
                        # Keep OSError's actual reason to distinguish a source
                        # generation race from disk/permission failures.
                        detail = (" detail=" + json.dumps({"errno": error.errno,
                            "reason": str(error)[:400]}, ensure_ascii=True)
                            if isinstance(error, OSError) else "")
                        error_detail = (f"public-dashboard revision_refresh_failed key={job.cache_key} "
                                        f"error={type(error).__name__}{detail}\n")
                    completed_at = time.monotonic()
                    # The existing private service journal owns these bounded
                    # spans. HTTP cache hits are not background-build latency,
                    # nor are gateway request clocks acquisition/fill clocks.
                    timing = {"event": "dashboard_revision_build", "query": cache_prefix,
                        "revision_token": job.revision_token, "ready": error_detail is None,
                        "queue_ms": round((admitted_at - job.first_requested_at) * 1000, 3),
                        "scope_wait_ms": round((build_started - admitted_at) * 1000, 3),
                        "build_ms": round((completed_at - build_started) * 1000, 3),
                        "oldest_request_to_ready_ms": round((completed_at - job.first_requested_at) * 1000, 3),
                        "latest_request_to_ready_ms": round((completed_at - job.latest_requested_at) * 1000, 3),
                        "superseded_pending_requests": job.superseded_pending_requests,
                        "clock_basis": "gateway_monotonic_not_acquisition_or_paper_fill"}
                    try:
                        if error_detail is not None:
                            sys.stderr.write(error_detail)
                        sys.stderr.write("public-dashboard revision_timing " + json.dumps(timing) + "\n")
                    except (OSError, ValueError):
                        # A broken log sink must not leave this query pinned
                        # forever or prevent a later verified view publishing.
                        self._cache_observation("revision_log_failed")
                    with self._cache_lock:
                        pending = self._revision_pending.pop(cache_prefix, None)
                        if pending is None:
                            self._revision_active.pop(cache_prefix, None)
                            return
                        self._revision_active[cache_prefix] = pending.cache_key
                        job = pending

            thread = threading.Thread(
                target=refresh_revision,
                name=f"public-revision-{revision_token[:32]}",
                daemon=True,
            )
            try:
                thread.start()
            except Exception:
                with self._cache_lock:
                    self._revision_active.pop(cache_prefix, None)
                    self._revision_pending.pop(cache_prefix, None)
                raise
        return fallback

    @staticmethod
    def _status_owner_prefix(prefix: str, revision: Mapping[str, Any]) -> str:
        # Financial content can remain identical across an executor restart,
        # while the browser must acknowledge a different engine generation.
        # Neither a fresh cache hit nor stale fallback may cross that owner.
        generation = revision.get("engine_generation")
        scope = prefix if generation is None else f"{prefix}owner:{generation}:"
        if prefix.startswith("tw-status:") and revision.get("public_quote_revision") and revision.get("history_revision"):
            # A newer acknowledged engine heartbeat may retain an as-of view;
            # a different official-price or history publication must not borrow
            # that old view (including a previously missing price).
            sources = (revision["public_quote_revision"], revision["history_revision"])
            scope += "sources:" + hashlib.sha256(repr(sources).encode()).hexdigest()[:24] + ":"
        return scope

    @staticmethod
    def _only_newer_engine_commit(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
        """Prove independent date/history/quote identities did not change."""
        generation = before.get("engine_generation")
        if not isinstance(generation, str) or not generation or generation != after.get("engine_generation"):
            return False
        for key in ("history_revision", "public_quote_revision"):
            if not isinstance(before.get(key), str) or not before[key] or before[key] != after.get(key):
                return False
        if (not isinstance(before.get("enabled_markets"), list)
                or before["enabled_markets"] != after.get("enabled_markets")
                or not isinstance(before.get("session_clock"), dict)
                or before["session_clock"] != after.get("session_clock")):
            return False
        old_content, new_content = before.get("content_revision"), after.get("content_revision")
        old_state, new_state = before.get("state_revision"), after.get("state_revision")
        if (any(type(value) is not int for value in (old_content, new_content, old_state, new_state))
                or new_content <= old_content or new_state <= old_state):
            return False
        old_token, new_token = before.get("engine_revision_token"), after.get("engine_revision_token")
        if not isinstance(old_token, str) or not isinstance(new_token, str):
            return False
        old_head, old_sep, old_tail = old_token.partition(":")
        new_head, new_sep, new_tail = new_token.partition(":")
        return bool(old_sep and new_sep and old_head == str(old_content) and new_head == str(new_content)
                    and old_tail == new_tail)

    def _committed_status_response(
        self, *, revision_reader: Callable[[], PreparedResponse],
        cache_key: Callable[[Mapping[str, Any]], str],
        builder: Callable[[], Mapping[str, Any]],
        display_session: str | None = None,
    ) -> PreparedResponse:
        """Bind the body and cache key to the revision observed at admission.

        A queued job may already have been superseded. Refresh its tiny receipt
        BEFORE the expensive projection, then verify again before publication.
        At most one retry absorbs a commit race; sustained source churn retains
        the query's prior bounded verified view rather than busy-retrying or
        blessing a mixed generation. The executor is never blocked by readers.
        """
        class CapturedStatusRekey(Exception):
            def __init__(self, payload, revision):
                self.payload = payload
                self.revision = revision

        def publishable(payload, sync, revision, *, superseded):
            if superseded:
                sync["snapshot_as_of_superseded"] = True
            sync["revision_token"] = revision.get("revision_token")
            sync["history_revision"] = revision.get("history_revision")
            if "public_quote_revision" in revision:
                sync["public_quote_revision"] = revision["public_quote_revision"]
            payload["service_sync"] = sync
            return payload

        for attempt in range(2):
            revision = _response_json(revision_reader())
            if display_session is not None and (
                (revision.get("session_clock") or {}).get("display_session_date") != display_session
            ):
                raise DashboardSnapshotChanged("dashboard session changed before status admission")

            def build_verified() -> Mapping[str, Any]:
                payload = dict(builder())
                captured = payload.pop("_verified_captured_commit", False) is True
                sync = dict(payload.get("service_sync") or {})
                expected_engine = revision.get("engine_revision_token")
                if expected_engine is not None and sync.get("revision_token") != expected_engine:
                    if captured:
                        # Capture can legitimately start after admission. The
                        # exact new engine commit can reuse this body only if
                        # all independent read-set identities stayed fixed.
                        after = _response_json(revision_reader())
                        if (self._only_newer_engine_commit(revision, after)
                                and sync.get("revision_token") == after.get("engine_revision_token")
                                and sync.get("engine_generation") == after.get("engine_generation")
                                and type(sync.get("content_revision")) is int
                                and sync["content_revision"] == after.get("content_revision")
                                and type(sync.get("state_revision")) is int
                                and revision["state_revision"] < sync["state_revision"] <= after["state_revision"]):
                            raise CapturedStatusRekey(payload, after)
                    raise DashboardSnapshotChanged("dashboard commit differs from requested revision")
                for field in ("engine_generation", "content_revision"):
                    if field in revision and sync.get(field) != revision[field]:
                        raise DashboardSnapshotChanged("dashboard commit identity changed before publication")
                after = _response_json(revision_reader())
                superseded = (captured and after.get("revision_token") != revision.get("revision_token")
                              and self._only_newer_engine_commit(revision, after))
                if after.get("revision_token") != revision.get("revision_token") and not superseded:
                    raise DashboardSnapshotChanged("dashboard source revision changed during status build")
                for field in ("engine_generation", "content_revision"):
                    if field in revision and after.get(field) != revision[field] and not (superseded and field == "content_revision"):
                        raise DashboardSnapshotChanged("dashboard owner changed during status build")
                return publishable(payload, sync, revision, superseded=superseded)

            try:
                return self.cached_local_json(
                    cache_key=cache_key(revision), ttl_seconds=55.0,
                    cache_control="no-store", stale_grace_seconds=120.0,
                    builder=build_verified, refresh_in_background=False)
            except DashboardSnapshotChanged:
                if attempt:
                    raise
                self._cache_observation("revision_commit_retry")
            except CapturedStatusRekey as read:
                def rebind_verified() -> Mapping[str, Any]:
                    latest = _response_json(revision_reader())
                    admitted = read.revision
                    same = all(latest.get(key) == admitted.get(key) for key in (
                        "revision_token", "engine_generation", "content_revision", "session_clock",
                        "enabled_markets", "history_revision", "public_quote_revision",
                    ))
                    if not same and not self._only_newer_engine_commit(admitted, latest):
                        raise DashboardSnapshotChanged("captured status lost its new publication scope")
                    return publishable(read.payload, dict(read.payload["service_sync"]), admitted,
                                       superseded=not same)

                try:
                    self._cache_observation("revision_capture_rekey")
                    return self.cached_local_json(
                        cache_key=cache_key(read.revision), ttl_seconds=55.0,
                        cache_control="no-store", stale_grace_seconds=120.0,
                        builder=rebind_verified, refresh_in_background=False)
                except DashboardSnapshotChanged:
                    if attempt:
                        raise
                    self._cache_observation("revision_commit_retry")
        raise AssertionError("bounded snapshot retry exhausted")  # pragma: no cover

    def tw_status(self, session_date: str | None = None) -> PreparedResponse:
        normalized_date = str(session_date or "").strip()
        # This journal is independently owned, not part of a paper commit.
        # Decode it BEFORE admitting that commit; a cold diagnostic read must
        # not make the subsequently captured financial state appear too new.
        from stockagent.live.tw_day_trade_dashboard import (
            dashboard_opening_attempt_rows, dashboard_opening_diagnostics, dated_opening_diagnostics,
        )
        opening_diagnostics = None
        opening_rows = None
        revision = _response_json(self.tw_revision())
        revision_token = str(
            revision.get("revision_token")
            or revision.get("state_revision")
            or "missing"
        )
        # Price/valuation facts advance through the durable content revision.
        # Keep time out of the key: adding a wall-clock bucket can start a
        # duplicate hundreds-of-MiB history scan at a minute boundary.  Once a
        # verified response exists, stale-while-refresh lets the first reader
        # after TTL return immediately while one background thread refreshes
        # source ages.  A new signal/mark/pre-open revision still gets a new
        # key and starts a rebuild immediately; an existing timestamped,
        # verified response remains visible only during that bounded rebuild.
        display_session = (revision.get("session_clock") or {}).get(
            "display_session_date"
        )
        date_scope = normalized_date or (
            f"latest@{display_session}" if display_session else "latest"
        )
        date_prefix = f"tw-status:{date_scope}:"
        cache_prefix = self._status_owner_prefix(date_prefix, revision)
        from stockagent.data.tw_current_trading_universe import receipt_path, TAIPEI
        try:
            registry = receipt_path(datetime.now(TAIPEI).date().isoformat()).stat()
            registry_token = f"{registry.st_mtime_ns}:{registry.st_size}"
        except OSError:
            registry_token = "official_registry_pending"
        cache_key = f"{cache_prefix}{revision_token}:registry:{registry_token}"

        def build_status() -> Mapping[str, Any]:
            raw = build_dashboard_snapshot(
                    state_dir=self.repo_root
                    / "artifacts/live/tw_day_trade_simulation",
                    preopen_readiness_path=self.repo_root
                    / "artifacts/discord_bot/preopen_readiness.json",
                    session_date=normalized_date or None,
                    maximum_event_rows=500,
                    maximum_mark_rows=32,
                    include_position_rows=False,
                    include_order_fill_rows=False,
                    # Completed-session position snapshots and immutable
                    # benchmark history already enumerate the public selector.
                    include_ledger_session_dates=False,
                    require_committed_revision=True,
                    captured_commit_as_of=True,
                    _opening_attempt_rows=opening_rows,
                    _opening_diagnostics=opening_diagnostics,
                )
            payload = sanitize_tw_status(
                raw, quote_source=self.public_quote_source, private_prices=self.is_owner,
            )
            if raw.get("_captured_commit_as_of") is True:
                # Internal proof is consumed before JSON serialization.
                payload["_verified_captured_commit"] = True
            return payload

        def build_response() -> PreparedResponse:
            nonlocal opening_diagnostics, opening_rows
            # The exact display day and the undated request consume identical
            # opening diagnostics. Keep financial date-scoped bodies separate.
            markets = revision.get("enabled_markets")
            if display_session and normalized_date in ("", display_session) and isinstance(markets, list) and markets:
                opening_diagnostics = dashboard_opening_diagnostics(
                    self.repo_root / "artifacts/live/tw_day_trade_simulation",
                    display_session, markets,
                )
            elif normalized_date:
                opening_diagnostics = dated_opening_diagnostics(
                    self.repo_root / "artifacts/live/tw_day_trade_simulation", normalized_date, markets)
            # Keep even the legacy, historical and changing-source paths out
            # of the financial admission window.
            if opening_diagnostics is None:
                opening_rows = dashboard_opening_attempt_rows(
                    self.repo_root / "artifacts/live/tw_day_trade_simulation")
            return self._committed_status_response(
                revision_reader=self.tw_revision,
                cache_key=lambda current: f"{self._status_owner_prefix(date_prefix, current)}{current.get('revision_token') or current.get('state_revision') or 'missing'}:registry:{registry_token}",
                builder=build_status,
                display_session=display_session if not normalized_date else None,
            )

        # An atomic history promotion can change the content revision and the
        # 358 MiB benchmark inode together.  Never use the fallback on the first
        # cold build, after its bounded stale window, or across dates.
        return self._revision_stale_or_build(
            cache_prefix=cache_prefix,
            cache_key=cache_key,
            revision_token=revision_token,
            builder=build_response,
        )

    def tw_public_data_status(self) -> PreparedResponse:
        """Return only official TW source progress used by the day-trade page."""

        return self.cached_local_json(
            cache_key=f"tw-public-data-status:{int(time.time() // 25)}",
            ttl_seconds=30.0,
            cache_control="no-store",
            stale_grace_seconds=60.0,
            builder=lambda: build_tw_public_monitor_status(self.repo_root),
        )

    def _paper_history_signature(self, topic: str) -> tuple:
        directory = {"tw": "tw_day_trade_simulation", "overnight": "tw_overnight_simulation"}[topic]
        root = self.repo_root / "artifacts/live" / directory
        names = ["marks.jsonl", "benchmark_marks.jsonl", "benchmark_history.json"]
        if topic == "overnight":
            names += ["overnight_history.json", "overnight_signal_history.parquet", "overnight_event_history.parquet"]
        paths = [*(root / name for name in names), benchmark_projection_head_path(root)]
        signatures = tuple((str(path), self.update_hub.signature(path)) for path in paths)
        if topic == "tw":
            signatures += carried_valuation_view.revision_scope(root)
        return signatures

    def _tw_history_revision(self, engine_generation: str | None, enabled_markets: list[str]) -> str:
        return hashlib.sha256(
            repr((self._paper_history_signature("tw"), engine_generation, enabled_markets)).encode("utf-8")
        ).hexdigest()[:16]

    def tw_revision(self) -> PreparedResponse:
        signature = tuple(
            self.update_hub.signature(path) for path in self.update_hub.paths["tw"]
            if path not in self.public_quote_source.paths
        )
        quote_revision = f"{self.public_quote_source.revision()}:{public_quote_display_policy().revision}"
        session_date = dashboard_session_clock(datetime.now(UTC)).get(
            "display_session_date"
        )

        def build() -> Mapping[str, Any]:
            payload = build_dashboard_revision(
                state_dir=self.repo_root / "artifacts/live/tw_day_trade_simulation",
                discord_service_status_path=self.repo_root
                / "artifacts/discord_bot/service_status.json",
            )
            history_revision = self._tw_history_revision(payload.get("engine_generation"), payload.get("enabled_markets"))
            payload["history_revision"] = history_revision
            payload["engine_revision_token"] = payload.get("revision_token") or "missing"
            payload["revision_token"] = (
                f"{payload.get('revision_token') or 'missing'}:{history_revision}:{quote_revision}"
            )
            payload["public_quote_revision"] = quote_revision
            return payload

        return self.cached_local_json(
            cache_key=f"tw-revision:{signature}:{session_date}:{quote_revision}",
            ttl_seconds=0.05,
            cache_control="no-store",
            stale_grace_seconds=0.0,
            builder=build,
        )

    def tw_live_events(self) -> PreparedResponse:
        return self._tw_live_view(events=True)

    def tw_live_snapshot(self) -> PreparedResponse:
        return self._tw_live_view(events=False)

    @staticmethod
    def _tw_paper_owner_scope(root: Path, *, include_mode_sessions: bool = False) -> tuple | None:
        from stockagent.live.tw_day_trade_service_sync import read_json_object, SERVICE_SYNC_FILENAME

        try:
            marker = read_json_object(root / SERVICE_SYNC_FILENAME)
        except (OSError, ValueError, TypeError):
            return None
        run, markets = marker.get("engine_run_id"), marker.get("enabled_markets")
        if (not isinstance(run, str) or not run or not isinstance(markets, list)
                or not markets or any(not isinstance(m, str) or not m for m in markets)
                or marker.get("simulation_only") is not True
                or marker.get("production_order_possible") is not False):
            return None
        sessions = ()
        if include_mode_sessions:
            modes = marker.get("modes")
            if not isinstance(modes, Mapping):
                return None
            sessions = tuple(row.get("session_date") if isinstance(row, Mapping) else None
                             for row in map(modes.get, markets))
            if any(day is not None and (not isinstance(day, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day))
                   for day in sessions):
                return None
        return (run, tuple(markets), datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat(),
                public_quote_display_policy().revision, sessions)

    def _retained_committed_paper_view(self, prefix: str, *, max_age: float = LIVE_PAPER_RETAIN_SECONDS,
                                       certified_scope: str | None = None) -> PreparedResponse | None:
        with self._cache_lock:
            now = time.monotonic()
            latest = max((entry for key, entry in self._cache.items()
                          if key.startswith(prefix) and now - entry.published_at <= max_age
                          and (certified_scope is None or entry.paper_readback_scope == certified_scope)),
                         key=lambda entry: entry.published_at, default=None)
            if latest is None:
                return None
            latest.last_accessed_at = now
            return replace(latest.response, retained_paper_view=True)

    def _tw_live_view(self, *, events: bool, retry_changed_ack: bool = True) -> PreparedResponse:
        """A bounded as-of frame independent of the signal notification catalog."""
        from stockagent.live.tw_day_trade_notifications import (
            committed_execution_revision, committed_valuation_revision,
        )
        from stockagent.live.tw_day_trade_service_sync import (
            read_json_object, SERVICE_SYNC_FILENAME,
        )
        root = self.repo_root / "artifacts/live/tw_day_trade_simulation"

        def identity(marker):
            run, markets = marker.get("engine_run_id"), marker.get("enabled_markets")
            if (not isinstance(run, str) or not run or not isinstance(markets, list)
                    or not markets or any(not isinstance(m, str) or not m for m in markets)
                    or marker.get("simulation_only") is not True
                    or marker.get("production_order_possible") is not False):
                raise PaperReadChanged("live paper view owner unavailable")
            modes = marker.get("modes")
            modes = modes if isinstance(modes, Mapping) else {}
            mode_sessions = tuple(
                item.get("session_date") if isinstance(item, Mapping) else None
                for item in map(modes.get, markets)
            )
            if any(day is not None and (not isinstance(day, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day))
                   for day in mode_sessions):
                raise PaperReadChanged("live paper view session scope unavailable")
            return run, tuple(markets), mode_sessions

        def scope():
            try:
                marker = read_json_object(root / SERVICE_SYNC_FILENAME)
            except (OSError, ValueError, TypeError) as error:
                raise PaperReadChanged("live paper view owner unavailable") from error
            extra = ()
            if not events:
                from stockagent.live.carried_valuation_view import head_path
                # The accepted valuation publisher can advance independently
                # of an unchanged trading account. Fence only its small head
                # and the native marks generation, not historical data scans.
                for path in (head_path(root), root / "marks.jsonl"):
                    try:
                        info = path.stat()
                        extra += ((info.st_ino, info.st_size, info.st_mtime_ns),)
                    except FileNotFoundError:
                        extra += (None,)
            return (identity(marker), datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat(),
                    public_quote_display_policy().revision, extra)

        boundary = scope()
        quote_revision = self.public_quote_source.revision()
        kind = "events" if events else "snapshot"
        scope_token = hashlib.sha256(repr(boundary).encode()).hexdigest()
        prefix = f"tw-live-paper-{kind}:{scope_token}:"

        def retain() -> PreparedResponse | None:
            # A failure neither refreshes the age nor populates the new key.
            # Owner, date, roster and display policy must still match. A
            # public quote tick by itself doesn't invalidate an already
            # verified as-of response; the new cache key still includes it.
            # Separate audiences have separate server instances and caches.
            if scope() != boundary:
                return None
            response = self._retained_committed_paper_view(prefix,
                max_age=RECENT_EVENTS_RETAIN_SECONDS if events else LIVE_PAPER_RETAIN_SECONDS)
            return response if response is not None and scope() == boundary else None

        if events:
            from stockagent.live.tw_day_trade_live_events import (
                build_committed_recent_events, committed_recent_events_head, paper_event_scope,
            )
            event_scope = paper_event_scope(*boundary[0])
            try:
                head = committed_recent_events_head(root, scope_sha256=event_scope)
                for _ in range(3):
                    if head is None:
                        break  # A legacy writer still has the bounded journal reader.

                    def build_projected_events():
                        return build_committed_recent_events(root, head,
                            quote_source=self.public_quote_source, private_prices=self.is_owner)

                    try:
                        response = self.cached_local_json(cache_key=f"{prefix}ack:{head['sha256']}:{quote_revision}",
                            cache_control="no-store", ttl_seconds=55.0, stale_grace_seconds=0.0,
                            refresh_in_background=False, builder=build_projected_events)
                    except (OSError, ValueError) as error:
                        # The inactive slot can be reused after two newer ACKs.
                        # Retry only on a different ACK, not on corrupt data.
                        after = committed_recent_events_head(root, scope_sha256=event_scope)
                        if after == head:
                            raise PaperReadChanged("acknowledged event projection unavailable") from error
                        head = after
                        continue
                    if scope() != boundary or self.public_quote_source.revision() != quote_revision:
                        raise DashboardSnapshotChanged("live paper view source scope changed before response")
                    return response
                else:
                    raise PaperReadChanged("event projection was superseded during read")
            except (PaperReadChanged, DashboardSnapshotChanged):
                retained = retain()
                if retained is None:
                    raise
                self._cache_observation("live_paper_retained")
                return retained

        receipt = load_service_sync(root)
        initial_ack = (receipt or {}).get("durability_ack")
        if receipt is not None and identity(receipt) != boundary[0]:
            raise PaperReadChanged("live paper view owner changed before capture")
        execution = committed_execution_revision(receipt)
        valuation = None if events else committed_valuation_revision(receipt)

        # A previously acknowledged frame is immediately usable within this
        # scope. Keep a cold reader's normal full admission window, but do not
        # spend it rereading busy legacy event journals on a warm update.
        last_good = retain() if events else None

        def build():
            if events:
                payload = build_live_paper_events(state_dir=root,
                    quote_source=self.public_quote_source, private_prices=self.is_owner,
                    captured_commit_as_of=True, retry_limit=1 if last_good is not None else 16)
            else:
                payload = build_live_paper_snapshot(state_dir=root,
                    quote_source=self.public_quote_source, private_prices=self.is_owner)
            if scope() != boundary or self.public_quote_source.revision() != quote_revision:
                raise DashboardSnapshotChanged("live paper view source scope changed")
            return payload

        cursor_known = execution is not None and (events or valuation is not None)
        try:
            if not cursor_known:
                retained = retain()
                if retained is not None:
                    self._cache_observation("live_paper_retained")
                    return retained
            # A cold reader still gets the canonical builder's bounded admission
            # window. A missing cursor never creates a fresh cache hit.
            response = self.cached_local_json(
                cache_key=f"{prefix}{execution}:{valuation}:{quote_revision}", cache_control="no-store",
                ttl_seconds=(55.0 if events else 0.5) if cursor_known else 0.0,
                stale_grace_seconds=0.0, refresh_in_background=False, builder=build)
        except (PaperReadChanged, DashboardSnapshotChanged):
            retained = retain()
            if retained is None:
                if not events and retry_changed_ack:
                    # No last good body: retry only on an actual new durable
                    # acknowledgment, with a new cache key and all fences.
                    # A silent/dead writer is not a reason for more full reads.
                    newer = load_service_sync(root)
                    if (newer and newer.get("durability_ack") and newer["durability_ack"] != initial_ack
                            and identity(newer) == boundary[0] and scope() == boundary):
                        self._cache_observation("live_snapshot_new_ack_retry")
                        return self._tw_live_view(events=False, retry_changed_ack=False)
                raise
            self._cache_observation("live_paper_retained")
            return retained
        if scope() != boundary:
            # Includes cache hits; there may have been a cutover while waiting.
            raise DashboardSnapshotChanged("live paper view source scope changed before response")
        return response

    def tw_history(
        self,
        range_key: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        resolution: str = "sampled",
        history_encoding: str = "minute_columns_v1",
    ) -> PreparedResponse:
        date_key = (
            f"{start_date or ''}:{end_date or ''}:{resolution}:{history_encoding}"
        )
        root = self.repo_root / "artifacts/live/tw_day_trade_simulation"

        def owner_scope():
            return self._tw_paper_owner_scope(root)

        boundary = owner_scope()
        scope_token = hashlib.sha256(repr(boundary).encode()).hexdigest()
        def history_token():
            if boundary is None:
                return self.content_token(history_only=True)
            run, markets, *_ = boundary
            # Same public identity as build_dashboard_revision; no dependency
            # on position, order, Discord or quote heartbeats.
            generation = hashlib.sha256(("public_paper_engine_v1:" + run).encode()).hexdigest()[:32]
            return self._tw_history_revision(generation, list(markets))
        cache_prefix = f"tw-history:{range_key}:{date_key}:{scope_token}:"

        def scoped_history(history_state=None):
            if owner_scope() != boundary:
                raise DashboardSnapshotChanged("paper history owner scope changed before construction")
            payload = sanitize_tw_history(build_dashboard_history_snapshot(
                state_dir=root, range_key=range_key, start_date=start_date, end_date=end_date,
                resolution=resolution, history_encoding=history_encoding,
                # The serialized gateway response already owns the cached copy.
                use_memory_cache=False, _committed_history_state=history_state,
            ), private_prices=self.is_owner)
            if owner_scope() != boundary:
                raise DashboardSnapshotChanged("paper history owner scope changed during construction")
            return payload

        def build_response() -> PreparedResponse:
            return self.cached_paper_json("tw", history_only=True,
                history_token=history_token if boundary is not None else None,
                cache_key=cache_prefix,
                ttl_seconds=55.0,
                cache_control="no-cache",
                stale_grace_seconds=0.0,
                builder=scoped_history,
            )

        # Do not key a newly captured result under a previous owner; otherwise
        # it could become that owner's warm retention candidate on recovery.
        response = build_response()
        if boundary is not None and owner_scope() != boundary:
            raise DashboardSnapshotChanged("paper history owner scope changed before response")
        return response

    def overnight_revision(self) -> PreparedResponse:
        signature = tuple(
            self.update_hub.signature(path)
            for path in self.update_hub.paths["overnight"]
            if path not in self.public_quote_source.paths
        )
        quote_revision = f"{self.public_quote_source.revision()}:{public_quote_display_policy().revision}"

        def build() -> Mapping[str, Any]:
            payload = build_dashboard_revision(
                state_dir=self.repo_root / "artifacts/live/tw_overnight_simulation",
                discord_service_status_path=self.repo_root
                / "artifacts/discord_bot/service_status.json",
                discord_markets_field="overnight_markets",
                discord_engine_revision_field="overnight_engine_state_revision",
            )
            history_revision = hashlib.sha256(
                repr((self._paper_history_signature("overnight"), payload.get("engine_generation"), payload.get("enabled_markets"))).encode("utf-8")
            ).hexdigest()[:16]
            payload["history_revision"] = history_revision
            payload["engine_revision_token"] = payload.get("revision_token") or "missing"
            payload["revision_token"] = (
                f"{payload.get('revision_token') or 'missing'}:{history_revision}:{quote_revision}"
            )
            payload["public_quote_revision"] = quote_revision
            return payload

        return self.cached_local_json(
            cache_key=f"overnight-revision:{signature}:{quote_revision}",
            ttl_seconds=0.05,
            cache_control="no-store",
            stale_grace_seconds=0.0,
            builder=build,
        )

    def overnight_status(self, session_date: str | None = None) -> PreparedResponse:
        normalized_date = str(session_date or "").strip()
        from stockagent.live.tw_day_trade_dashboard import dashboard_opening_attempt_rows
        opening_rows = None
        revision = _response_json(self.overnight_revision())
        revision_token = str(
            revision.get("revision_token")
            or revision.get("state_revision")
            or "missing"
        )

        def build() -> Mapping[str, Any]:
            payload = sanitize_tw_status(
                build_dashboard_snapshot(
                    state_dir=self.repo_root / "artifacts/live/tw_overnight_simulation",
                    discord_service_status_path=self.repo_root
                    / "artifacts/discord_bot/service_status.json",
                    session_date=normalized_date or None,
                    maximum_event_rows=500,
                    maximum_mark_rows=32,
                    include_position_rows=False,
                    include_ledger_session_dates=False,
                    discord_markets_field="overnight_markets",
                    discord_engine_revision_field="overnight_engine_state_revision",
                    _opening_attempt_rows=opening_rows,
                    require_committed_revision=True,
                ), quote_source=self.public_quote_source, private_prices=self.is_owner,
            )
            payload["product"] = "tw_overnight"
            payload["model_adapter_notice"] = (
                "13:20 target weights temporarily reuse the day-trade checkpoint; "
                "the model has not been trained for overnight risk"
            )
            history_path = (
                self.repo_root
                / "artifacts/live/tw_overnight_simulation/overnight_history.json"
            )
            try:
                history = json.loads(history_path.read_text())
            except (OSError, ValueError, json.JSONDecodeError):
                history = {}
            payload["historical_replay"] = {
                key: history.get(key)
                for key in (
                    "status",
                    "start_date",
                    "end_date",
                    "session_count",
                    "mark_count",
                    "signal_count",
                    "event_count",
                    "position_count",
                    "generated_at",
                    "missing_1325_count",
                    "close_fallback_count",
                    "valuation_stale_market_count",
                    "unresolved_prior_position_count",
                    "blocked_close_signal_count",
                )
            }
            payload["source_contract"] = {
                "switch": "the dashboard and executor roll to the current verified session at 13:00 Asia/Taipei, then wait",
                "signal": "calculation starts at 13:20 using the current quote and temporary day-trade model weights",
                "replay": "history before this live clock change retains prior-feature 13:25 targets, official close/open counterfactual prices, and a disclosed same-close fallback when 13:25 data are absent; it is not an exchange fill claim",
                "entry_fill": "legal-limit LMT_ROD is submitted after the 13:20 calculation and before 13:30; fill uses the actual close auction print",
                "fees": "ordinary cash-stock commission and ordinary stock or ETF transaction tax",
                "comparison": "history sizes each new cohort from pre-entry account equity; absolute equity remains cumulative and the selected-period percentage resets to zero",
                "benchmarks": "this adapter has no day-trade benchmark ledger",
                "benchmark_history": "the overnight curve contains two auction events per completed session and does not interpolate minute prices",
                "eligibility": "buy permission and ordinary next-day short-open inventory are evaluated separately from day-trade eligibility",
                "depth_limit": "full requested quantity is a paper-auction assumption; level-one data cannot prove queue allocation",
                "bracket_fill": "orders use same-session legal price limits and are settled only by an actual auction print",
                "terminal_flatten": "no same-day terminal flatten; a proven close fill must remain open overnight",
                "exit_schedule": "next-session legal-limit LMT_ROD from 08:30; fill uses the actual opening auction print at or after 09:00",
                "latency": "13:20 calculation start, signal publication, consumer discovery and ledger timestamps are recorded separately",
                "simtrade": "indicative matching is displayed as waiting and is never a fill",
                "queue": "paper quantity assumes full auction allocation and makes no exchange fill claim",
            }
            return payload

        date_prefix = f"overnight-status:{normalized_date or 'latest'}:"
        cache_prefix = self._status_owner_prefix(date_prefix, revision)

        def build_response() -> PreparedResponse:
            nonlocal opening_rows
            opening_rows = dashboard_opening_attempt_rows(
                self.repo_root / "artifacts/live/tw_overnight_simulation")
            return self._committed_status_response(
                revision_reader=self.overnight_revision,
                cache_key=lambda current: f"{self._status_owner_prefix(date_prefix, current)}{current.get('revision_token') or current.get('state_revision') or 'missing'}",
                builder=build)

        return self._revision_stale_or_build(
            cache_prefix=cache_prefix, cache_key=f"{cache_prefix}{revision_token}",
            revision_token=revision_token, builder=build_response)

    def overnight_history(
        self,
        range_key: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        resolution: str = "sampled",
        history_encoding: str = "minute_columns_v1",
    ) -> PreparedResponse:
        date_key = (
            f"{start_date or ''}:{end_date or ''}:{resolution}:{history_encoding}"
        )
        revision_token = self.content_token("overnight", history_only=True)
        return self.cached_paper_json("overnight", source_token=revision_token, history_only=True,
            cache_key=f"overnight-history:{range_key}:{date_key}:{revision_token}",
            ttl_seconds=55.0,
            cache_control="no-cache",
            stale_grace_seconds=HISTORY_STALE_GRACE_SECONDS,
            builder=lambda history_state=None: sanitize_tw_history(
                build_dashboard_history_snapshot(
                    state_dir=self.repo_root / "artifacts/live/tw_overnight_simulation",
                    range_key=range_key,
                    start_date=start_date,
                    end_date=end_date,
                    resolution=resolution,
                    history_encoding=history_encoding,
                    use_memory_cache=False,
                    _committed_history_state=history_state,
                ), private_prices=self.is_owner,
            ),
        )

    def openbb_status(self) -> PreparedResponse:
        return self.cached_local_json(
            cache_key="openbb-status",
            ttl_seconds=8.0,
            cache_control="no-store",
            stale_grace_seconds=0.0,
            builder=lambda: build_openbb_public_status(self.repo_root),
        )

    def shioaji_status(self) -> PreparedResponse:
        snapshot = _verified_recent_shioaji_status(self.repo_root)
        if snapshot is not None:
            payload, signature = snapshot
            return self.cached_local_json(
                cache_key=f"shioaji-status-snapshot:{signature}",
                ttl_seconds=MAX_SHIOAJI_SNAPSHOT_AGE_SECONDS,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: payload,
            )
        return self.cached_local_json(
            cache_key="shioaji-status",
            ttl_seconds=8.0,
            cache_control="no-store",
            stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
            builder=lambda: build_shioaji_public_status(self.repo_root),
        )

    def openbb_history(self, range_key: str) -> PreparedResponse:
        return self.cached_local_json(
            cache_key=f"openbb-history:{range_key}",
            ttl_seconds=55.0,
            cache_control="no-cache",
            stale_grace_seconds=HISTORY_STALE_GRACE_SECONDS,
            builder=lambda: build_openbb_public_history(self.repo_root, range_key),
        )

    def data_monitor_status(
        self,
        *,
        shioaji_status: Mapping[str, Any] | None = None,
        openbb_status: Mapping[str, Any] | None = None,
    ) -> PreparedResponse:
        snapshot_path = (
            self.repo_root / "artifacts/live/data_monitor/public_status.json"
        )
        try:
            stat = snapshot_path.stat()
        except FileNotFoundError:
            stat = None
        if stat is not None:
            signature = (
                stat.st_dev,
                stat.st_ino,
                stat.st_size,
                stat.st_mtime_ns,
            )

            def read_snapshot() -> Mapping[str, Any]:
                payload = json.loads(snapshot_path.read_text(encoding="utf-8"))
                if not isinstance(payload, Mapping):
                    raise ValueError("data-monitor public snapshot is not an object")
                if payload.get("read_only") is not True:
                    raise ValueError("data-monitor public snapshot is not read-only")
                if payload.get("production_control_possible") is not False:
                    raise ValueError(
                        "data-monitor public snapshot exposes production control"
                    )
                return payload

            return self.cached_local_json(
                cache_key=f"data-monitor-status-snapshot:{signature}",
                ttl_seconds=45.0,
                cache_control="no-store",
                stale_grace_seconds=60.0,
                builder=read_snapshot,
            )
        if shioaji_status is None:
            shioaji_status = _response_json(self.shioaji_status())
        if openbb_status is None:
            openbb_status = _response_json(self.openbb_status())
        return self.cached_local_json(
            cache_key="data-monitor-status",
            ttl_seconds=8.0,
            cache_control="no-store",
            stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
            builder=lambda: build_data_monitor_public_status(
                self.repo_root,
                shioaji_status=shioaji_status,
                openbb_status=openbb_status,
            ),
        )

    def data_monitor_summary(self) -> PreparedResponse:
        def build() -> Mapping[str, Any]:
            projection = _verified_data_monitor_summary(self.repo_root)
            if projection is not None:
                return projection
            payload = _response_json(self.data_monitor_status())
            return project_data_monitor_summary(payload)

        return self.cached_local_json(
            cache_key="data-monitor-summary",
            ttl_seconds=8.0,
            cache_control="no-store",
            stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
            builder=build,
        )

    def data_monitor_details(self) -> PreparedResponse:
        """Return the deferred source registry without repeating the overview."""

        def build() -> Mapping[str, Any]:
            payload = _response_json(self.data_monitor_status())
            return {
                key: payload[key]
                for key in (
                    "schema_version",
                    "generated_at_utc",
                    "read_only",
                    "production_control_possible",
                    "sources",
                )
                if key in payload
            }

        return self.cached_local_json(
            cache_key="data-monitor-details",
            ttl_seconds=8.0,
            cache_control="no-store",
            stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
            builder=build,
        )

    def data_monitor_provider(
        self, provider: str, *, offset: int = 0, limit: int = 30,
        search: str = "", operation: str = "all", market: str = "all",
    ) -> PreparedResponse:
        """Only serialize the selected owner label, not the full registry."""

        def build() -> Mapping[str, Any]:
            payload = _response_json(self.data_monitor_status())
            selected = project_provider_detail(
                payload, provider, offset=offset, limit=limit, search=search,
                operation=operation, market=market,
            )
            if selected is None:
                raise PublicRouteNotFound(provider)
            return selected

        request_key = json.dumps([provider, offset, limit, search, operation, market], ensure_ascii=False)
        digest = hashlib.sha256(request_key.encode("utf-8")).hexdigest()
        return self.cached_local_json(
            cache_key=f"data-monitor-provider:{digest}",
            ttl_seconds=8.0,
            cache_control="no-store",
            stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
            builder=build,
        )

    def data_monitor_ticks(self, *, provider: str = "all", market: str = "all", kind: str = "all",
                           search: str = "", detail: bool = False, offset: int = 0, limit: int = 30) -> PreparedResponse:
        """Project producer-owned Tick metadata; never query a source or its database."""
        def build() -> Mapping[str, Any]:
            payload = _response_json(self.data_monitor_status())
            return tick_page(payload.get("tick_inventory") or {}, provider=provider, market=market,
                             kind=kind, search=search, detail=detail, offset=offset, limit=limit)

        request_key = json.dumps([provider, market, kind, search, detail, offset, limit], ensure_ascii=False)
        digest = hashlib.sha256(request_key.encode()).hexdigest()
        return self.cached_local_json(
            cache_key=f"data-monitor-ticks:{digest}", ttl_seconds=8.0, cache_control="no-store",
            stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS, builder=build,
        )

    def data_monitor_series(self, **filters) -> PreparedResponse:
        """Filter producer snapshots only; source databases and data stay private."""
        def build() -> Mapping[str, Any]:
            payload = _response_json(self.data_monitor_status())
            return series_page(payload.get("bar_inventory") or {}, payload.get("tick_inventory") or {}, **filters)
        digest = hashlib.sha256(json.dumps(filters, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        return self.cached_local_json(cache_key=f"data-monitor-series:{digest}", ttl_seconds=8.,
            cache_control="no-store", stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS, builder=build)

    def data_monitor_storage(self) -> PreparedResponse:
        """Read a small observer-owned projection; no disk walk or remote calls."""
        def build() -> Mapping[str, Any]:
            try:
                snapshot = read_storage_snapshot(service_path("data_monitor/storage_status.json", root=self.repo_root))
            except (OSError, ValueError):
                snapshot = {}
            try:
                snapshot["efficiency"] = read_storage_snapshot(service_path("data_monitor/storage_efficiency.json", root=self.repo_root))
            except (OSError, ValueError):
                pass
            try:
                snapshot["service_layout_generation"] = read_storage_snapshot(self.repo_root / "service_data/layout_generation.json")
            except (OSError, ValueError):
                pass
            for key, name in (("d_backup_inventory", "d_backup_inventory.json"),
                              ("c_wsl_inventory", "c_wsl_inventory.json"),
                              ("d_pack_layout", "d_pack_layout.json"),
                              ("cached_archive_footprint", "cached_archive_footprint.json"),
                              ("source_daily_capacity", "source_daily_capacity.json"),
                              ("d_pack_layout_progress", "d_pack_layout_progress.json"),
                              ("d_backup_inventory_progress", "d_backup_inventory_progress.json")):
                try:
                    snapshot[key] = read_storage_snapshot(service_path("data_monitor/" + name, root=self.repo_root))
                except (OSError, ValueError):
                    pass
            try:
                projection=read_storage_snapshot(service_path('data_monitor/staged_source_progress.json',root=self.repo_root))
                operations=snapshot.get('operations')
                if isinstance(operations,dict):
                    snapshot['operations']={**operations,'staged_source_projection':projection}
            except (OSError,ValueError):
                pass
            try:
                snapshot['metadata_scratch_maintenance'] = read_storage_snapshot(Path(
                    '/var/lib/stockagent-storage-pressure/metadata-scratch/status.json'))
            except (OSError, ValueError):
                pass
            try:
                snapshot["d_pack_trial"] = read_storage_snapshot(Path(
                    "/srv/stockagent-workspace/verify/format-trial-tw-options-20261105T1049.json"))
            except (OSError, ValueError):
                pass
            return storage_public_status(snapshot)
        return self.cached_local_json(cache_key="data-monitor-storage", ttl_seconds=8.,
            cache_control="no-store", stale_grace_seconds=0., builder=build)

    def data_monitor_features(self) -> PreparedResponse:
        """Serve the separately materialized, read-only field inventory."""

        snapshot = self.repo_root / "artifacts/live/data_monitor/feature_inventory.json"
        try:
            stat = snapshot.stat()
        except FileNotFoundError:
            stat = None
        if stat is None:
            return self.cached_local_json(
                cache_key="data-monitor-features:missing",
                ttl_seconds=45.0,
                cache_control="no-store",
                stale_grace_seconds=60.0,
                builder=lambda: {
                    "schema_version": 1, "read_only": True,
                    "production_control_possible": False,
                    "summary": {"state": "waiting_inventory", "fields": 0},
                    "rows": [],
                },
            )
        signature = metadata_signature(stat)

        def build() -> PreparedResponse:
            # The producer already writes compact public JSON. Keep its exact
            # bytes after validation instead of allocating and serializing a
            # second 37 MB object graph on the first visitor's request.
            with snapshot.open("rb") as stream:
                opened = metadata_signature(os.fstat(stream.fileno()))
                body = stream.read()
                finished = metadata_signature(os.fstat(stream.fileno()))
            if signature != opened or signature != finished or signature != metadata_signature(snapshot.stat()):
                raise ValueError("data-monitor feature snapshot changed during read")

            def reject_nonfinite(value: str) -> None:
                raise ValueError(f"data-monitor feature snapshot has non-finite JSON: {value}")

            factored = (load_feature_projection(snapshot, descriptor=json.loads(body))
                        if b'data-monitor-feature-projection-v2' in body[:160] else None)
            if factored is not None:
                return _prepared(
                    factored.materialize_body()+b'\n',
                    content_type="application/json; charset=utf-8",
                    cache_control="public, max-age=30, stale-while-revalidate=90",
                )
            if not trusted_feature_snapshot(snapshot, source_stat=stat, body=body):
                # The sidecar is only an optional producer proof. Never trust
                # a missing, stale or tampered receipt over the JSON contract.
                payload = json.loads(body, parse_constant=reject_nonfinite)
                if not isinstance(payload, Mapping) or payload.get("read_only") is not True:
                    raise ValueError("data-monitor feature snapshot is not read-only")
                if payload.get("production_control_possible") is not False or not isinstance(payload.get("rows"), list):
                    raise ValueError("data-monitor feature snapshot has invalid public contract")
            return _prepared(
                body if body.endswith(b"\n") else body + b"\n",
                content_type="application/json; charset=utf-8",
                cache_control="no-store",
            )

        return self._cached_response(
            cache_key=f"data-monitor-features:{signature}",
            ttl_seconds=45.0,
            stale_grace_seconds=60.0,
            builder=build,
        )

    def _trusted_feature_page_preview(self) -> tuple[tuple[int, ...], Mapping[str, Any]] | None:
        """Use a source-digest-bound first page without parsing all 53 MiB."""

        snapshot = self.repo_root / "artifacts/live/data_monitor/feature_inventory.json"
        try:
            source_stat = snapshot.stat()
        except FileNotFoundError:
            return None
        signature = metadata_signature(source_stat)
        with self._feature_page_lock:
            cached = self._feature_page_preview
            if cached is not None and cached[0] == snapshot and cached[1] == signature:
                return signature, cached[2]
            preview = trusted_feature_preview(snapshot, source_stat=source_stat)
            if preview is None:
                return None
            self._feature_page_preview = (snapshot, signature, preview)
            return signature, preview

    def _feature_index(self) -> FeaturePageIndex:
        """Parse one producer generation once, then page it without re-reading 53 MiB."""

        snapshot = self.repo_root / "artifacts/live/data_monitor/feature_inventory.json"
        try:
            signature = metadata_signature(snapshot.stat())
        except FileNotFoundError:
            return FeaturePageIndex.from_payload(
                {
                    "schema_version": 1,
                    "read_only": True,
                    "production_control_possible": False,
                    "summary": {"state": "waiting_inventory", "fields": 0},
                    "rows": [],
                },
                source_signature=(0, 0, 0, 0, 0),
            )
        with self._feature_page_lock:
            cached = self._feature_page_index
            if cached is not None and cached[0] == snapshot and cached[1] == signature:
                return cached[2]
            with snapshot.open("rb") as stream:
                opened = metadata_signature(os.fstat(stream.fileno()))
                body = stream.read()
                finished = metadata_signature(os.fstat(stream.fileno()))
            if (
                signature != opened or signature != finished
                or signature != metadata_signature(snapshot.stat())
            ):
                raise ValueError("data-monitor feature snapshot changed during read")

            # Paging must inspect the DTO even if a producer sidecar exists;
            # the sidecar is only an accelerator for the legacy full-byte route.
            index = FeaturePageIndex.from_json(body, source_signature=signature)
            if signature != metadata_signature(snapshot.stat()):
                raise ValueError("data-monitor feature snapshot changed during validation")
            self._feature_page_index = (snapshot, signature, index)
            return index

    def _small_source_page(
        self, *, offset: int, limit: int, search: str, category: str,
        source: str, revision: str | None,
    ) -> dict[str, Any] | None:
        """Use source-bound small pages; missing proof takes the full path."""

        snapshot = self.repo_root / "artifacts/live/data_monitor/feature_inventory.json"
        try:
            source_stat = snapshot.stat()
        except FileNotFoundError:
            return None
        signature = metadata_signature(source_stat)
        with self._feature_page_lock:
            cached = self._feature_source_pages
            if cached is None or cached[0] != snapshot or cached[1] != signature:
                trusted = trusted_feature_source_pages(snapshot, source_stat=source_stat)
                try:
                    current_signature = metadata_signature(snapshot.stat())
                except OSError:
                    return None
                if trusted is None or signature != current_signature:
                    return None
                pages, preview = trusted
                self._feature_source_pages = (snapshot, signature, pages, preview)
            else:
                pages, preview = cached[2], cached[3]
            source_rows = pages.get(source)
            if source_rows is None:
                return None
            return page_from_source_rows(
                rows=source_rows, preview=preview,
                revision=feature_page_revision(signature),
                requested_revision=revision, offset=offset, limit=limit,
                search=search, category=category,
            )

    def data_monitor_feature_page(
        self, *, offset: int = 0, limit: int = 80, search: str = "",
        category: str = "all", source: str = "all", revision: str | None = None,
    ) -> PreparedResponse:
        """Return all matching fields through bounded, generation-safe pages."""

        def build() -> PreparedResponse:
            try:
                factored = load_feature_projection(self.repo_root/'artifacts/live/data_monitor/feature_inventory.json')
            except FileNotFoundError:
                factored = None
            if factored is not None:
                page = factored.page(offset=offset, limit=limit, search=search,
                    category=category, source=source, requested_revision=revision)
                return _prepared(
                    (json.dumps(page, ensure_ascii=False, separators=(",", ":"), allow_nan=False)+"\n").encode(),
                    content_type="application/json; charset=utf-8", cache_control="no-store")
            source_page = (
                self._small_source_page(
                    offset=offset, limit=limit, search=search,
                    category=category, source=source, revision=revision,
                ) if source != "all" else None
            )
            preview = (
                self._trusted_feature_page_preview()
                if source_page is None and offset == 0 and limit <= FEATURE_PREVIEW_LIMIT
                and not search and category == "all" and source == "all"
                else None
            )
            if source_page is not None:
                page = source_page
            elif preview is None:
                page = self._feature_index().page(
                    offset=offset, limit=limit, search=search,
                    category=category, source=source, requested_revision=revision,
                )
            else:
                signature, projection = preview
                current_revision = feature_page_revision(signature)
                page = {
                    "schema_version": 1,
                    "read_only": True,
                    "production_control_possible": False,
                    "generated_at_utc": projection.get("generated_at_utc"),
                    "revision": current_revision,
                    "reset_required": revision is not None and revision != current_revision,
                    "offset": 0,
                    "limit": limit,
                    "matching_total": projection["summary"]["fields"],
                    "has_more": limit < projection["summary"]["fields"],
                    "summary": projection["summary"],
                    "filters": projection["filters"],
                    "rows": projection["rows"][:limit],
                }
            return _prepared(
                (json.dumps(page, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8"),
                content_type="application/json; charset=utf-8",
                cache_control="no-store",
            )

        return self._measured_build(build)

    def public_overview(self) -> Mapping[str, Any]:
        if not self.can_view_all_pages:
            # Do not read private provider inventories/quotas just to discard
            # them. Public visitors need only these two strategy summaries.
            sources = {
                "tw": self.repo_root / "artifacts/live/tw_day_trade_simulation",
                "overnight": self.repo_root / "artifacts/live/tw_overnight_simulation",
            }
            result: dict[str, Any] = {"schema_version": 1, "generated_at_utc": datetime.now(UTC).isoformat(),
                                      "access": access_description(owner=False)}
            failed = []
            for name, directory in sources.items():
                try:
                    kwargs = ({"opening_gate_path": directory / "preopen_readiness.json"}
                              if name == "overnight" else {})
                    summary = build_compact_tw_overview_status(directory, **kwargs)
                    result[name] = build_public_overview({}, summary, {}, overnight=summary)[
                        "tw" if name == "tw" else "overnight"]
                except Exception:
                    result[name] = {"health": "unavailable", "source_age_seconds": None,
                                    "modes": None, "open_positions": None}
                    failed.append(name)
            result["unavailable_sources"] = failed
            return result
        unavailable_sources: list[str] = []

        def read_source(
            name: str, reader: Callable[[], Mapping[str, Any]]
        ) -> Mapping[str, Any]:
            """A failed peer must not hide unrelated, verified landing cards."""
            try:
                return reader()
            except Exception as error:
                unavailable_sources.append(name)
                # Neither upstream messages nor local paths belong in the DTO.
                sys.stderr.write(
                    f"public-dashboard overview_source_failed source={name} "
                    f"error={type(error).__name__}\n"
                )
                return {"health": "unavailable", "state": "unavailable"}

        # These sources are independent.  Build their verified snapshots on
        # the critical path concurrently, then reuse Shioaji/OpenBB in the
        # dependent all-data projection instead of reading them twice.
        executor = ThreadPoolExecutor(
            max_workers=5,
            thread_name_prefix="public-overview",
        )
        deadline = time.monotonic() + OVERVIEW_PEER_WAIT_SECONDS
        try:
            taifex_future = executor.submit(
                self.cached_json,
                cache_key="taifex-status",
                upstream_url=f"{self.taifex_upstream}/api/status",
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                sanitizer=sanitize_taifex_status,
            )
            tw_future = executor.submit(
                self.cached_local_json,
                cache_key="tw-overview-status",
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=OVERVIEW_STALE_GRACE_SECONDS,
                builder=lambda: build_compact_tw_overview_status(
                    self.repo_root / "artifacts/live/tw_day_trade_simulation"
                ),
            )
            overnight_future = executor.submit(
                self.cached_local_json,
                cache_key="overnight-overview-status",
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=OVERVIEW_STALE_GRACE_SECONDS,
                builder=lambda: build_compact_tw_overview_status(
                    self.repo_root / "artifacts/live/tw_overnight_simulation",
                    opening_gate_path=self.repo_root
                    / "artifacts/live/tw_overnight_simulation/preopen_readiness.json",
                ),
            )
            shioaji_future = executor.submit(self.shioaji_status)
            openbb_future = executor.submit(self.openbb_status)
            def peer_result(future: Any) -> Mapping[str, Any]:
                return _response_json(future.result(
                    timeout=max(0.0, deadline - time.monotonic())
                ))

            taifex = read_source("taifex", lambda: peer_result(taifex_future))
            tw = read_source("tw", lambda: peer_result(tw_future))
            overnight = read_source("overnight", lambda: peer_result(overnight_future))
            shioaji = read_source("shioaji", lambda: peer_result(shioaji_future))
            openbb = read_source("openbb", lambda: peer_result(openbb_future))
        finally:
            # A timed-out peer remains bounded by its upstream timeout; do not
            # make unrelated landing cards wait for executor context cleanup.
            executor.shutdown(wait=False, cancel_futures=True)
        data_monitor = read_source(
            "data_monitor",
            lambda: _response_json(self.data_monitor_status(
                shioaji_status=shioaji, openbb_status=openbb,
            )),
        )
        try:
            finlab_quota = json.loads(
                (self.repo_root / "artifacts/live/finlab/quota_latest.json").read_text(
                    encoding="utf-8"
                )
            )
        except (OSError, ValueError):
            finlab_quota = {}
        result = build_public_overview(
            taifex,
            tw,
            shioaji,
            openbb,
            data_monitor,
            self.traffic_observer.snapshot(),
            overnight=overnight,
            finlab_quota=finlab_quota,
            finmind_status=read_source("finmind", lambda: build_finmind_public_status(self.repo_root)),
            tej_status=read_source("tej", lambda: build_tej_public_status(self.repo_root)),
        )
        for name in unavailable_sources:
            # A source read failure is unknown, not an observed zero inventory.
            result[name] = {key: None for key in result[name]}
            if name == "tej":
                result[name]["state"] = "unavailable"
            else:
                result[name]["health"] = "unavailable"
        result["unavailable_sources"] = unavailable_sources
        return result


class PublicDashboardHandler(BaseHTTPRequestHandler):
    server: PublicDashboardServer
    server_version = "StockAgentPublicGateway"
    sys_version = ""
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def handle(self) -> None:
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError):
            # A browser can cancel a keep-alive request while navigating or
            # refreshing.  The response writer already handles this case; the
            # request-line reader needs the same narrow treatment so normal
            # client disconnects do not become server tracebacks.
            return

    def _security_headers(self) -> None:
        if self.close_connection:
            self.send_header("Connection", "close")
        request_started_ns = getattr(self, "_request_started_ns", None)
        if isinstance(request_started_ns, int):
            elapsed_ms = (time.perf_counter_ns() - request_started_ns) / 1_000_000
            fields = [f"app;dur={elapsed_ms:.3f}"]
            metrics = getattr(self.server.request_metrics, "current", None)
            if metrics is not None:
                fields.extend(
                    (
                        f"cache_wait;dur={metrics['cache_wait_ms']:.3f}",
                        f"build;dur={metrics['build_ms']:.3f}",
                    )
                )
                if metrics["cache"]:
                    fields.append(
                        'cache;desc="' + "+".join(sorted(metrics["cache"])) + '"'
                    )
            self.send_header("Server-Timing", ", ".join(fields))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-XSS-Protection", "0")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Cross-Origin-Opener-Policy", "same-origin")
        self.send_header("Cross-Origin-Resource-Policy", "same-origin")
        self.send_header("Origin-Agent-Cluster", "?1")
        self.send_header("X-Permitted-Cross-Domain-Policies", "none")
        self.send_header(
            "Permissions-Policy",
            "accelerometer=(), autoplay=(), camera=(), display-capture=(), "
            "encrypted-media=(), fullscreen=(), geolocation=(), gyroscope=(), "
            "magnetometer=(), microphone=(), payment=(), picture-in-picture=(), "
            "publickey-credentials-get=(), screen-wake-lock=(), usb=(), "
            "web-share=()",
        )
        self.send_header("X-Robots-Tag", "noindex, nofollow, noarchive")
        self.send_header("X-StockAgent-Audience", self.server.audience)
        if getattr(self.server, "verified_code_version", None):
            self.send_header("X-StockAgent-Public-Version", self.server.verified_code_version)
        if getattr(self.server,"verified_ui_version",None):
            self.send_header("X-StockAgent-UI-Version", self.server.verified_ui_version)
        self.send_header(
            "Content-Security-Policy",
            # Cloudflare's challenge injector reads response-header nonces.
            # Keep inline scripts/handlers blocked; never use unsafe-inline.
            "default-src 'self'; script-src 'self' 'nonce-" + secrets.token_urlsafe(24) + "'; style-src 'self'; "
            "img-src 'self' data:; connect-src 'self'; object-src 'none'; "
            "font-src 'self'; media-src 'none'; frame-src 'none'; "
            "worker-src 'none'; manifest-src 'none'; base-uri 'none'; "
            "form-action 'none'; frame-ancestors 'none'; "
            "script-src-attr 'none'; style-src-attr 'none'",
        )

    def _write_body(self, body: bytes) -> None:
        started = time.perf_counter()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # Browser navigation and aborted fetches are normal client events.
            return
        finally:
            metrics = getattr(self.server.request_metrics, "current", None)
            if metrics is not None:
                metrics["write_ms"] += (time.perf_counter() - started) * 1000
        self._response_body_bytes += len(body)

    def send_response(self, code: int, message: str | None = None) -> None:
        self._response_status = int(code)
        super().send_response(code, message)

    def _send_prepared(
        self,
        status: HTTPStatus,
        response: PreparedResponse,
        *,
        head_only: bool,
    ) -> None:
        encoding = _preferred_encoding(
            ",".join(self.headers.get_all("Accept-Encoding", [])),
            gzip_available=response.gzip_body is not response.body,
        )
        if encoding is None:
            status = HTTPStatus.NOT_ACCEPTABLE
            response = _prepared(
                b'{"error":"no_acceptable_content_encoding"}\n',
                content_type="application/json; charset=utf-8",
                cache_control="no-store",
            )
        use_gzip = encoding == "gzip"
        body = response.gzip_body if use_gzip else response.body
        etag = response.gzip_etag if use_gzip else response.etag
        sensitive = response.content_type.startswith(("application/json", "text/html"))
        cache_control = response.cache_control
        if sensitive:
            # A retained owner validator must never validate a public response
            # after the same browser moves between LAN/VPN identities.
            etag = f'"{self.server.audience}-{etag.strip(chr(34))}"'
            cache_control = "private, no-store" if self.server.can_view_all_pages else "no-store"
        if response.retained_paper_view:
            cache_control = "no-store"
        if status == HTTPStatus.OK and not response.retained_paper_view and _etag_matches(
            self.headers.get("If-None-Match"), etag
        ):
            self.send_response(HTTPStatus.NOT_MODIFIED)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", cache_control)
            self.send_header("Vary", "Accept-Encoding")
            self._security_headers()
            self.end_headers()
            return
        self.send_response(status)
        self.send_header("Content-Type", response.content_type)
        if status == HTTPStatus.OK and self.path.partition("?")[0] in _WINDOW_ROUTES:
            self.send_header("X-StockAgent-Detail-Window", str(PUBLIC_DETAIL_WINDOW_LIMIT))
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache_control)
        self.send_header("ETag", etag)
        self.send_header("Vary", "Accept-Encoding")
        if response.retained_paper_view:
            self.send_header("X-StockAgent-Paper-View", "retained")
        if use_gzip:
            self.send_header("Content-Encoding", "gzip")
        self._security_headers()
        self.end_headers()
        if not head_only:
            self._write_body(body)

    def _send_json(
        self,
        status: HTTPStatus,
        payload: Mapping[str, Any],
        *,
        head_only: bool,
        cache_control: str = "no-store",
    ) -> None:
        body = (
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        self._send_prepared(
            status,
            _prepared(
                body,
                content_type="application/json; charset=utf-8",
                cache_control=cache_control,
            ),
            head_only=head_only,
        )

    def _redirect(self, location: str, *, head_only: bool) -> None:
        body = b"redirecting\n"
        self.send_response(HTTPStatus.PERMANENT_REDIRECT)
        self.send_header("Location", location)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "public, max-age=300")
        self._security_headers()
        self.end_headers()
        if not head_only:
            self._write_body(body)

    def _static_response(self, path: str) -> PreparedResponse | None:
        provider_prefix = "/data-monitor/providers/"
        if path.startswith(provider_prefix) and path.endswith("/"):
            segment = path[len(provider_prefix):-1]
            if (segment not in {"", ".", ".."} and len(segment) <= 512 and
                    re.fullmatch(r"(?:[A-Za-z0-9_.~!$&'()*+,;=:@-]|%[0-9A-Fa-f]{2})+", segment)):
                return self.server.cached_static(
                    self.server.data_monitor_static_root / "provider.html",
                    content_type="text/html; charset=utf-8",
                    cache_control="no-cache, must-revalidate",
                )
            return None
        routes: dict[str, tuple[Path, str, str]] = {
            "/": (
                self.server.public_static_root / "index.html",
                "text/html; charset=utf-8",
                "public, max-age=60",
            ),
            "/public.css": (
                self.server.public_static_root / "public.css",
                "text/css; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/public.js": (
                self.server.public_static_root / "public.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/dashboard-core.css": (
                self.server.public_static_root / "dashboard-core.css",
                "text/css; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/dashboard-core.js": (
                self.server.public_static_root / "dashboard-core.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/dashboard-responsive.css": (
                self.server.public_static_root / "dashboard-responsive.css",
                "text/css; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/dashboard-acquisition.css": (
                self.server.public_static_root / "dashboard-acquisition.css",
                "text/css; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/dashboard-acquisition.js": (
                self.server.public_static_root / "dashboard-acquisition.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/time-axis.js": (
                self.server.public_static_root / "time-axis.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/feature-page-constraints.js": (
                self.server.public_static_root / "feature-page-constraints.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/feature-page-contract.js": (
                self.server.public_static_root / "feature-page-contract.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/vendor/uplot/uPlot.iife.min.js": (
                self.server.public_static_root / "vendor/uplot/uPlot.iife.min.js",
                "text/javascript; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/vendor/uplot/uPlot.min.css": (
                self.server.public_static_root / "vendor/uplot/uPlot.min.css",
                "text/css; charset=utf-8",
                IMMUTABLE_ASSET_CACHE_CONTROL,
            ),
            "/robots.txt": (
                self.server.public_static_root / "robots.txt",
                "text/plain; charset=utf-8",
                "public, max-age=3600",
            ),
        }
        for prefix, root in (
            ("/taifex/", self.server.taifex_static_root),
            ("/tw-day-trade/", self.server.tw_static_root),
            ("/tw-overnight/", self.server.overnight_static_root),
            ("/shioaji/", self.server.shioaji_static_root),
            ("/finlab/", self.server.finlab_static_root),
            ("/finmind/", self.server.finmind_static_root),
            ("/news/", self.server.news_static_root),
            ("/tej/", self.server.tej_static_root),
            ("/openbb/", self.server.openbb_static_root),
            ("/data-monitor/", self.server.data_monitor_static_root),
            ("/training/", self.server.repo_root / "services/training_dashboard"),
            ("/traffic/", self.server.traffic_static_root),
        ):
            suffix = path.removeprefix(prefix) if path.startswith(prefix) else None
            if suffix in {"", "index.html"}:
                routes[path] = (
                    root / "index.html",
                    "text/html; charset=utf-8",
                    "no-cache, must-revalidate" if prefix in {"/tw-day-trade/", "/tw-overnight/", "/finlab/", "/finmind/", "/news/", "/tej/"} else "public, max-age=60",
                )
            elif prefix == "/training/" and suffix in {"experiment/", "history/"}:
                routes[path] = (root / (suffix.rstrip("/") + ".html"), "text/html; charset=utf-8", "no-store")
            elif prefix == "/tw-day-trade/" and suffix in {"stock/", "market/"}:
                routes[path] = (root / (suffix.rstrip("/") + ".html"), "text/html; charset=utf-8", "no-cache, must-revalidate")
            elif prefix == "/tw-day-trade/" and suffix == "research.css":
                routes[path] = (root / suffix, "text/css; charset=utf-8", IMMUTABLE_ASSET_CACHE_CONTROL)
            elif suffix == "app.js" or (prefix == "/training/" and suffix in {"experiment.js", "history.js", "final-folds.js"}) or (
                prefix == "/data-monitor/" and suffix in {"provider.js", "ticks.js", "storage.js"}
            ) or (
                prefix in {"/tw-day-trade/", "/tw-overnight/"}
                and suffix
                in {
                    "presentation.js",
                    "detail-components.js",
                    "chart-renderer.js",
                    "published-signals.js",
                    "execution-notifications.js",
                    "live-snapshot.js",
                    "research-candidates.js",
                    *(('research.js', 'score-attribution.js', 'research-library.js', 'research-visuals.js', 'research-archive.js') if prefix == '/tw-day-trade/' else ()),
                }
            ):
                routes[path] = (
                    root / suffix,
                    "text/javascript; charset=utf-8",
                    "no-cache, must-revalidate" if prefix in {"/finlab/", "/finmind/", "/news/", "/tej/"} else IMMUTABLE_ASSET_CACHE_CONTROL,
                )
            elif suffix == "styles.css" or (prefix == "/data-monitor/" and suffix in {"ticks.css", "storage.css"}) or (
                prefix == "/traffic/" and suffix == "performance.css"
            ):
                routes[path] = (
                    root / suffix,
                    "text/css; charset=utf-8",
                    IMMUTABLE_ASSET_CACHE_CONTROL,
                )
        selected = routes.get(path)
        if selected is None:
            return None
        target, content_type, cache_control = selected
        return self.server.cached_static(
            target,
            content_type=content_type,
            cache_control=cache_control,
        )

    @staticmethod
    def _date_query(raw_query: str) -> str | None:
        try:
            query = parse_qs(
                raw_query,
                keep_blank_values=True,
                strict_parsing=False,
                max_num_fields=1,
            )
            if set(query) - {"date"} or any(
                len(values) != 1 for values in query.values()
            ):
                raise InvalidPublicRequest("unsupported or repeated query field")
            value = str(query.get("date", [""])[0]).strip()
            if not value:
                return None
            date.fromisoformat(value)
            return value
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid date query") from error

    @staticmethod
    def _research_minute_query(raw_query: str) -> tuple[str, str]:
        try:
            query = parse_qs(raw_query, keep_blank_values=True, max_num_fields=2)
            if set(query) != {"market", "date"} or any(len(values) != 1 for values in query.values()):
                raise ValueError("invalid fields")
            market, day = query["market"][0], query["date"][0]
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", market) or date.fromisoformat(day).isoformat() != day:
                raise ValueError("invalid parameters")
            return market, day
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid research minute query") from error

    @staticmethod
    def _tej_feature_query(raw_query: str) -> dict[str, Any]:
        try:
            query = parse_qs(raw_query, keep_blank_values=True, max_num_fields=5)
            if set(query) - {"offset", "limit", "q", "table", "phase"} or any(len(v) != 1 for v in query.values()):
                raise ValueError("invalid fields")
            offset = int(query.get("offset", ["0"])[0])
            limit = int(query.get("limit", ["50"])[0])
            search, table_id, phase = (query.get(k, [default])[0] for k, default in (("q", ""), ("table", ""), ("phase", "all")))
            if (not 0 <= offset <= 1_000_000 or not 1 <= limit <= 100 or len(search) > 120
                    or any(ord(c) < 32 for c in search) or phase not in {"all", "P1", "P2", "P3"}
                    or table_id and not re.fullmatch(r"[a-f0-9]{24}", table_id)):
                raise ValueError("invalid parameters")
            return {"offset": offset, "limit": limit, "search": search, "table_id": table_id, "phase": phase}
        except ValueError as error:
            raise InvalidPublicRequest("invalid TEJ feature page") from error

    @staticmethod
    def _provider_query(raw_query: str) -> dict[str, Any]:
        try:
            query = parse_qs(raw_query, keep_blank_values=True, max_num_fields=6)
        except ValueError as error:
            raise InvalidPublicRequest("invalid provider query") from error
        allowed = {"name", "offset", "limit", "q", "state", "market"}
        if "name" not in query or set(query) - allowed or any(len(values) != 1 for values in query.values()):
            raise InvalidPublicRequest("provider name required")
        provider = query["name"][0]
        if not 0 < len(provider) <= 200 or any(ord(char) < 32 for char in provider):
            raise InvalidPublicRequest("invalid provider name")
        try:
            offset = int(query.get("offset", ["0"])[0])
            limit = int(query.get("limit", ["30"])[0])
        except ValueError as error:
            raise InvalidPublicRequest("invalid provider page") from error
        search = query.get("q", [""])[0].strip()
        operation = query.get("state", ["all"])[0]
        market = query.get("market", ["all"])[0]
        if (not 0 <= offset <= 10000 or not 1 <= limit <= 1500 or len(search) > 120 or
                any(ord(char) < 32 for char in search) or
                operation not in {"all", "catching_up", "streaming", "waiting_publication", "complete", "unable",
                                  "deferred", "control", "reference"} or
                not re.fullmatch(r"all|[a-z_]{1,40}", market)):
            raise InvalidPublicRequest("invalid provider filters")
        return {"provider": provider, "offset": offset, "limit": limit,
                "search": search, "operation": operation, "market": market}

    @staticmethod
    def _tick_query(raw_query: str) -> dict[str, Any]:
        try:
            query = parse_qs(raw_query, keep_blank_values=True, max_num_fields=7)
            allowed = {"provider", "market", "kind", "q", "detail", "offset", "limit"}
            if set(query) - allowed or any(len(values) != 1 for values in query.values()):
                raise ValueError("unsupported or repeated field")
            provider = query.get("provider", ["all"])[0]
            market = query.get("market", ["all"])[0]
            kind = query.get("kind", ["all"])[0]
            search = query.get("q", [""])[0].strip()
            detail = query.get("detail", ["0"])[0]
            offset = int(query.get("offset", ["0"])[0])
            limit = int(query.get("limit", ["30"])[0])
            if (not 0 < len(provider) <= 200 or len(search) > 120 or
                    any(ord(c) < 32 for c in provider + search) or market not in {"all", *TICK_MARKETS} or
                    kind not in {"all", *TICK_KINDS} or detail not in {"0", "1"} or
                    not 0 <= offset <= 1_000_000 or not 1 <= limit <= 100):
                raise ValueError("invalid filters")
            return {"provider": provider, "market": market, "kind": kind, "search": search,
                    "detail": detail == "1", "offset": offset, "limit": limit}
        except ValueError as error:
            raise InvalidPublicRequest("invalid Tick inventory query") from error

    @staticmethod
    def _series_query(raw_query: str) -> dict[str, Any]:
        try:
            query = parse_qs(raw_query, keep_blank_values=True, max_num_fields=8)
            allowed = {"provider", "market", "kind", "grain", "q", "detail", "offset", "limit"}
            if set(query) - allowed or any(len(v) != 1 for v in query.values()):
                raise ValueError("unsupported or repeated field")
            grain = query.pop("grain", ["all"])[0]
            kind = query.pop("kind", ["all"])[0]
            if grain not in {"all", *GRAINS} or kind not in {"all", *SERIES_KINDS}:
                raise ValueError("invalid series filters")
            # The original Tick route remains unchanged and retains its strict
            # query contract. Share its common validation, not its kind domain.
            parsed = PublicDashboardHandler._tick_query(urlencode({k: v[0] for k, v in query.items()}))
            return {**parsed, "grain": grain, "kind": kind}
        except ValueError as error:
            raise InvalidPublicRequest("invalid series inventory query") from error

    @staticmethod
    def _feature_page_query(raw_query: str) -> "FeaturePageQuery":
        try:
            query = parse_qs(raw_query, keep_blank_values=True, max_num_fields=6)
            allowed = {"offset", "limit", "q", "category", "source", "revision"}
            if set(query) - allowed or any(len(values) != 1 for values in query.values()):
                raise InvalidPublicRequest("unsupported or repeated feature query field")
            offset = int(query.get("offset", ["0"])[0])
            limit = int(query.get("limit", ["80"])[0])
            search = query.get("q", [""])[0].strip()
            category = query.get("category", ["all"])[0]
            source = query.get("source", ["all"])[0]
            revision = query.get("revision", [None])[0]
            if (
                not 0 <= offset <= 1_000_000 or not 1 <= limit <= 5_000
                or len(search) > 120 or any(ord(char) < 32 for char in search)
                or not re.fullmatch(r"all|[a-z_]{1,40}", category)
                or not 0 < len(source) <= 200
                or any(ord(char) < 32 for char in source)
                or (revision is not None and not re.fullmatch(r"[0-9a-f]{32}", revision))
                or (offset > 0 and revision is None)
            ):
                raise InvalidPublicRequest("invalid feature page query")
            return {
                "offset": offset, "limit": limit, "search": search,
                "category": category, "source": source, "revision": revision,
            }
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid feature page query") from error

    @staticmethod
    def _signal_query(raw_query: str, *, allow_hide_zero_targets: bool = False) -> str:
        try:
            query = parse_qs(
                raw_query,
                keep_blank_values=True,
                strict_parsing=False,
                max_num_fields=9 + 2 * int(allow_hide_zero_targets),
            )
            allowed = {
                "date",
                "start_date",
                "end_date",
                "mode",
                "symbol",
                "status",
                "offset",
                "limit",
            }
            if allow_hide_zero_targets:
                allowed.add("hide_zero_targets")
                allowed.add("revision_scope")
            allowed.add("window")
            if set(query) - allowed or any(
                len(values) != 1 for values in query.values()
            ):
                raise InvalidPublicRequest("unsupported or repeated query field")
            mode = str(query.get("mode", [""])[0])[:64]
            symbol = str(query.get("symbol", [""])[0])[:32]
            status = str(query.get("status", ["all"])[0])[:32]
            session_date = str(query.get("date", [""])[0]).strip()
            start_date = str(query.get("start_date", [""])[0]).strip()
            end_date = str(query.get("end_date", [""])[0]).strip()
            if session_date:
                date.fromisoformat(session_date)
            if start_date:
                date.fromisoformat(start_date)
            if end_date:
                date.fromisoformat(end_date)
            if start_date and end_date and start_date > end_date:
                raise InvalidPublicRequest("start_date must not be after end_date")
            offset = int(query.get("offset", ["0"])[0])
            if offset < 0 or offset > 10_000_000:
                raise InvalidPublicRequest("offset is outside the public range")
            limit = _public_detail_limit(query, offset, PUBLIC_SIGNAL_LIMIT)
            normalized = {"date": session_date}
            if start_date:
                normalized["start_date"] = start_date
            if end_date:
                normalized["end_date"] = end_date
            normalized.update(
                {
                    "mode": mode,
                    "symbol": symbol,
                    "status": status,
                    "offset": offset,
                    "limit": limit,
                }
            )
            if "hide_zero_targets" in query:
                hide_zero_targets = query["hide_zero_targets"][0]
                if hide_zero_targets not in {"0", "1"}:
                    raise InvalidPublicRequest("hide_zero_targets must be 0 or 1")
                normalized["hide_zero_targets"] = hide_zero_targets
            if "revision_scope" in query:
                revision_scope = query["revision_scope"][0]
                if revision_scope not in {"all", "latest"}:
                    raise InvalidPublicRequest("revision_scope must be all or latest")
                normalized["revision_scope"] = revision_scope
            return urlencode(normalized)
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid signal query") from error

    @staticmethod
    def _history_range_query(raw_query: str) -> str:
        try:
            query = parse_qs(
                raw_query,
                keep_blank_values=True,
                strict_parsing=False,
                max_num_fields=1,
            )
            if set(query) - {"range"} or any(
                len(values) != 1 for values in query.values()
            ):
                raise InvalidPublicRequest("unsupported or repeated query field")
            value = str(query.get("range", ["1d"])[0]).strip().lower() or "1d"
            if value not in {"1h", "1d", "1w", "1mo", "1q", "1y", "all"}:
                raise InvalidPublicRequest("unsupported chart range")
            return value
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid history query") from error

    @staticmethod
    def _traffic_history_query(raw_query: str) -> str:
        try:
            query = parse_qs(
                raw_query,
                keep_blank_values=True,
                strict_parsing=False,
                max_num_fields=1,
            )
            if set(query) - {"range"} or any(
                len(values) != 1 for values in query.values()
            ):
                raise InvalidPublicRequest("unsupported or repeated query field")
            value = str(query.get("range", ["24h"])[0]).strip().lower() or "24h"
            if value not in _TRAFFIC_HISTORY_RANGES:
                raise InvalidPublicRequest("unsupported traffic history range")
            return value
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid traffic history query") from error

    @staticmethod
    def _tw_history_query(raw_query: str) -> dict[str, str | None]:
        try:
            query = parse_qs(
                raw_query,
                keep_blank_values=True,
                strict_parsing=False,
                max_num_fields=5,
            )
            if set(query) - {
                "range", "start_date", "end_date", "resolution", "encoding"
            } or any(
                len(values) != 1 for values in query.values()
            ):
                raise InvalidPublicRequest("unsupported or repeated query field")
            range_key = str(query.get("range", ["1d"])[0]).strip().lower() or "1d"
            resolution = str(query.get("resolution", ["sampled"])[0])
            encoding_key = str(query.get("encoding", ["v1"])[0]).strip().lower()
            history_encoding = {
                "v1": "minute_columns_v1",
                "v2": "minute_columns_v2",
            }.get(encoding_key)
            if resolution not in {"sampled", "1m"}:
                raise InvalidPublicRequest("unsupported history resolution")
            if history_encoding is None:
                raise InvalidPublicRequest("unsupported history encoding")
            if resolution != "1m" and "encoding" in query:
                raise InvalidPublicRequest("history encoding requires 1m resolution")
            if range_key not in {"1h", "1d", "1w", "1mo", "1q", "1y", "all"}:
                raise InvalidPublicRequest("unsupported chart range")
            start_date = str(query.get("start_date", [""])[0]).strip() or None
            end_date = str(query.get("end_date", [""])[0]).strip() or None
            if start_date is not None:
                date.fromisoformat(start_date)
            if end_date is not None:
                date.fromisoformat(end_date)
            if (
                start_date is not None
                and end_date is not None
                and start_date > end_date
            ):
                raise InvalidPublicRequest(
                    "history start_date must not be after end_date"
                )
            return {
                "range_key": range_key,
                "start_date": start_date,
                "end_date": end_date,
                "resolution": resolution,
                "history_encoding": history_encoding,
            }
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid TW history query") from error

    @staticmethod
    def _event_query(raw_query: str) -> str:
        try:
            query = parse_qs(
                raw_query,
                keep_blank_values=True,
                strict_parsing=False,
                max_num_fields=8,
            )
            allowed = {
                "date",
                "start_date",
                "end_date",
                "mode",
                "symbol",
                "offset",
                "limit",
                "window",
            }
            if set(query) - allowed or any(
                len(values) != 1 for values in query.values()
            ):
                raise InvalidPublicRequest("unsupported or repeated query field")
            mode = str(query.get("mode", [""])[0])[:64]
            symbol = str(query.get("symbol", [""])[0])[:32]
            session_date = str(query.get("date", [""])[0]).strip()
            start_date = str(query.get("start_date", [""])[0]).strip()
            end_date = str(query.get("end_date", [""])[0]).strip()
            if session_date:
                date.fromisoformat(session_date)
            if start_date:
                date.fromisoformat(start_date)
            if end_date:
                date.fromisoformat(end_date)
            if start_date and end_date and start_date > end_date:
                raise InvalidPublicRequest("start_date must not be after end_date")
            offset = int(query.get("offset", ["0"])[0])
            # Session projections page by offset without materializing the
            # intervening event dictionaries. Keep a finite public bound.
            if offset < 0 or offset > 10_000_000:
                raise InvalidPublicRequest("offset is outside the public range")
            limit = _public_detail_limit(query, offset, PUBLIC_EVENT_LIMIT)
            normalized = {"date": session_date}
            if start_date:
                normalized["start_date"] = start_date
            if end_date:
                normalized["end_date"] = end_date
            normalized.update(
                {
                    "mode": mode,
                    "symbol": symbol,
                    "offset": offset,
                    "limit": limit,
                }
            )
            return urlencode(normalized)
        except InvalidPublicRequest:
            raise
        except (ValueError, OverflowError) as error:
            raise InvalidPublicRequest("invalid event query") from error

    def _api_response(self, path: str, raw_query: str) -> PreparedResponse:
        if path in PERSONAL_RESEARCH_APIS and not self.server.is_owner:
            raise PublicRouteNotFound(path)
        if raw_query and path in _PUBLIC_API_ROUTES and path not in _QUERY_API_ROUTES:
            raise InvalidPublicRequest("endpoint does not accept query fields")
        if path == "/api/access":
            return _prepared((json.dumps(access_description(audience=self.server.audience)) + "\n").encode(),
                             content_type="application/json; charset=utf-8", cache_control="no-store")
        if path == "/api/overview":
            return self.server.cached_local_json(
                cache_key="public-overview",
                ttl_seconds=55.0,
                cache_control="no-store",
                stale_grace_seconds=OVERVIEW_STALE_GRACE_SECONDS,
                builder=self.server.public_overview,
            )
        if path == "/taifex/api/status":
            return self.server.cached_json(
                cache_key="taifex-status",
                upstream_url=f"{self.server.taifex_upstream}/api/status",
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                sanitizer=sanitize_taifex_status,
            )
        if path == "/taifex/api/history":
            range_key = self._history_range_query(raw_query)
            return self.server.cached_json(
                cache_key=f"taifex-history:{range_key}",
                upstream_url=(
                    f"{self.server.taifex_upstream}/api/history?"
                    f"{urlencode({'range': range_key})}"
                ),
                ttl_seconds=55.0,
                cache_control="no-cache",
                # The upstream already coalesces/rebuilds its history. A second
                # SWR layer would hold the previous minute for another refresh.
                stale_grace_seconds=0.0,
                sanitizer=sanitize_taifex_history,
            )
        if path == "/tw-day-trade/api/status":
            return self.server.tw_status(self._date_query(raw_query))
        if path == "/tw-day-trade/api/revision":
            if raw_query:
                raise InvalidPublicRequest("revision does not accept query fields")
            return self.server.tw_revision()
        if path == "/tw-day-trade/api/history":
            history_query = self._tw_history_query(raw_query)
            return self.server.tw_history(
                str(history_query["range_key"]),
                start_date=history_query["start_date"],
                end_date=history_query["end_date"],
                resolution=history_query["resolution"],
                history_encoding=history_query["history_encoding"],
            )
        if path == "/tw-day-trade/api/public-data-status":
            if raw_query:
                raise InvalidPublicRequest(
                    "public data status does not accept query fields"
                )
            return self.server.tw_public_data_status()
        if path == "/tw-day-trade/api/summary":
            session_date = self._date_query(raw_query)
            return self.server.cached_local_json(
                cache_key=f"tw-summary:{session_date or 'latest'}",
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: summarize_tw_status(
                    _response_json(self.server.tw_status(session_date))
                ),
            )
        if path == '/tw-day-trade/api/notifications':
            if raw_query:
                raise InvalidPublicRequest('notifications do not accept query fields')
            return self.server.tw_execution_notification()
        if path == "/tw-day-trade/api/published-signals":
            # This producer-owned target view is deliberately independent of
            # the paper commit fence. It never includes orders or fills.
            from stockagent.live.tw_day_trade_notifications import published_signal_revision

            observed = datetime.now(UTC)
            token = published_signal_revision(self.server.repo_root, observed_at=observed)
            return self.server.cached_local_json(
                cache_key=f"tw-published-signals:{token}",
                ttl_seconds=0.5,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: build_published_signal_snapshot(repo_root=self.server.repo_root, observed_at=observed),
            )
        if path in PERSONAL_RESEARCH_APIS or path in {"/tw-day-trade/api/stock-research", "/tw-day-trade/api/stock-score-attribution",
                    "/tw-day-trade/api/stock-official-history", "/tw-day-trade/api/market-research",
                    "/tw-day-trade/api/research-features", "/tw-day-trade/api/stock-profile",
                    "/tw-day-trade/api/market-observations"}:
            scope = path.rsplit("/", 1)[-1]
            if scope == "research-features" and not self.server.is_owner:
                raise PublicRouteNotFound(path)
            try:
                query = {"stock-research": stock_research_query, "stock-score-attribution": stock_attribution_query,
                         "stock-signal-versions": stock_versions_query, "research-library": research_library_query,
                         "stock-official-history": stock_official_query,
                         "stock-profile": stock_history_query, "market-observations": market_research_query,
                         "market-research": market_research_query,
                         "research-features": panel_research_query}[scope](raw_query)
                now = datetime.now(ZoneInfo("Asia/Taipei"))
                if "date" in query and not "1990-01-01" <= query["date"] <= now.date().isoformat():
                    raise ValueError("research date is out of scope")
            except ValueError as error:
                raise InvalidPublicRequest("invalid research query") from error
            repo = self.server.repo_root
            if scope == "research-library":
                def builder():
                    try:
                        return build_research_library(repo=repo, query=query, now=now, owner=self.server.is_owner)
                    except ValueError as error:
                        raise InvalidPublicRequest("invalid source selection") from error
                # Profile steps carry their own generation-fenced continuation.
                # An HTTP cache hit must not stall or impersonate scan progress.
                ttl = 0.0 if query["kind"] == "profile" else 3.0
            elif scope == "stock-signal-versions":
                def builder():
                    try:
                        return build_stock_versions(repo=repo,query=query,now=now)
                    except ValueError as error:
                        raise InvalidPublicRequest("invalid signal version selection") from error
                ttl = 1.0
            elif scope == "stock-research":
                builder = lambda: build_stock_research(repo=repo, state_dir=repo / "artifacts/live/tw_day_trade_simulation",
                    query=query, owner=self.server.is_owner, now=now)
                ttl = 5.0
            elif scope == "stock-score-attribution":
                builder = lambda: build_stock_score_attribution(repo=repo, state_dir=repo / "artifacts/live/tw_day_trade_simulation",
                    query=query, owner=self.server.is_owner, now=now)
                ttl = 10.0
            elif scope == "stock-official-history":
                builder = lambda: build_stock_official_history(quotes=self.server.public_quote_source, query=query, now=now)
                ttl = 30.0
            elif scope in {"stock-profile", "market-observations"}:
                builder = lambda: build_official_research_facts(repo=repo, query=query, now=now,
                                                               market=scope == "market-observations")
                ttl = 60.0
            elif scope == "market-research":
                builder = lambda: build_market_research(repo=repo, query=query, owner=self.server.is_owner, now=now)
                ttl = 30.0
            else:
                builder = lambda: build_panel_research(repo=repo, query=query, now=now)
                ttl = 60.0
            return self.server.cached_local_json(
                cache_key=f"tw-{scope}:{urlencode(sorted(query.items()))}", ttl_seconds=0.0 if query.get("view")=="close" else ttl,
                cache_control="no-store", stale_grace_seconds=0.0, builder=builder,
            )
        if path == "/tw-day-trade/api/research-candidates":
            if raw_query:
                raise InvalidPublicRequest("research candidates do not accept query fields")
            return self.server.cached_local_json(
                cache_key="tw-research-candidates", ttl_seconds=60.0,
                cache_control="no-store", stale_grace_seconds=0.0,
                builder=lambda: build_research_candidates(repo_root=self.server.repo_root),
            )
        if path == "/tw-day-trade/api/research-minute":
            market, day = self._research_minute_query(raw_query)
            return self.server.cached_local_json(
                cache_key=f"tw-research-minute:{market}:{day}", ttl_seconds=0.0,
                cache_control="no-store", stale_grace_seconds=0.0, refresh_in_background=False,
                builder=lambda: build_research_minute_replay(
                    repo_root=self.server.repo_root, market=market, session_date=day,
                ),
            )
        if path == "/tw-day-trade/api/live-snapshot":
            if raw_query:
                raise InvalidPublicRequest("live snapshot does not accept query fields")
            return self.server.tw_live_snapshot()
        if path == "/tw-day-trade/api/live-events":
            if raw_query:
                raise InvalidPublicRequest("live events do not accept query fields")
            return self.server.tw_live_events()
        if path == "/tw-day-trade/api/signals":
            normalized = self._signal_query(raw_query, allow_hide_zero_targets=True)
            query = parse_qs(normalized, keep_blank_values=True)
            return self.server.cached_paper_json("tw", cache_key=f"tw-signals:{normalized}:",
                journal_names=("signals.jsonl",),
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: sanitize_tw_signals(
                    build_dashboard_signal_page(
                        state_dir=self.server.repo_root
                        / "artifacts/live/tw_day_trade_simulation",
                        session_date=str(query.get("date", [""])[0]) or None,
                        start_date=str(query.get("start_date", [""])[0]) or None,
                        end_date=str(query.get("end_date", [""])[0]) or None,
                        mode=str(query.get("mode", [""])[0]),
                        symbol=str(query.get("symbol", [""])[0]),
                        status=str(query.get("status", ["all"])[0]),
                        hide_zero_targets=query.get("hide_zero_targets", ["0"])[0] == "1",
                        revision_scope=query.get("revision_scope", ["all"])[0],
                        offset=int(query.get("offset", ["0"])[0]),
                        limit=int(query.get("limit", [str(PUBLIC_SIGNAL_LIMIT)])[0]),
                    ), quote_source=self.server.public_quote_source, private_prices=self.server.is_owner,
                ),
            )
        if path == "/tw-day-trade/api/positions":
            normalized = self._signal_query(raw_query)
            query = parse_qs(normalized, keep_blank_values=True)
            return self.server.cached_paper_json("tw", cache_key=f"tw-positions:{normalized}:",
                projection_only=any(query.get(key, [""])[0] for key in ("date", "start_date", "end_date")),
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: sanitize_tw_positions(
                    build_dashboard_position_page(
                        state_dir=self.server.repo_root
                        / "artifacts/live/tw_day_trade_simulation",
                        session_date=str(query.get("date", [""])[0]) or None,
                        start_date=str(query.get("start_date", [""])[0]) or None,
                        end_date=str(query.get("end_date", [""])[0]) or None,
                        mode=str(query.get("mode", [""])[0]),
                        symbol=str(query.get("symbol", [""])[0]),
                        status=str(query.get("status", ["all"])[0]),
                        offset=int(query.get("offset", ["0"])[0]),
                        limit=int(query.get("limit", [str(PUBLIC_SIGNAL_LIMIT)])[0]),
                    ), quote_source=self.server.public_quote_source, private_prices=self.server.is_owner,
                ),
            )
        if path == "/tw-day-trade/api/events":
            normalized = self._event_query(raw_query)
            query = parse_qs(normalized, keep_blank_values=True)
            session_date = str(query.get("date", [""])[0]) or None
            start_date = str(query.get("start_date", [""])[0]) or None
            end_date = str(query.get("end_date", [""])[0]) or None
            mode = str(query.get("mode", [""])[0])
            symbol = str(query.get("symbol", [""])[0])
            offset = int(query.get("offset", ["0"])[0])
            limit = int(query.get("limit", [str(PUBLIC_EVENT_LIMIT)])[0])
            return self.server.cached_paper_json("tw", cache_key=f"tw-events:{normalized}:",
                journal_names=("orders.jsonl", "fills.jsonl"),
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: sanitize_tw_events(
                    build_dashboard_event_page(
                        state_dir=self.server.repo_root
                        / "artifacts/live/tw_day_trade_simulation",
                        session_date=session_date,
                        start_date=start_date,
                        end_date=end_date,
                        mode=mode,
                        symbol=symbol,
                        offset=offset,
                        limit=limit,
                    ), quote_source=self.server.public_quote_source, private_prices=self.server.is_owner,
                ),
            )
        if path == "/tw-overnight/api/status":
            return self.server.overnight_status(self._date_query(raw_query))
        if path == "/tw-overnight/api/revision":
            if raw_query:
                raise InvalidPublicRequest("revision does not accept query fields")
            return self.server.overnight_revision()
        if path == "/tw-overnight/api/history":
            history_query = self._tw_history_query(raw_query)
            return self.server.overnight_history(
                str(history_query["range_key"]),
                start_date=history_query["start_date"],
                end_date=history_query["end_date"],
                resolution=history_query["resolution"],
                history_encoding=history_query["history_encoding"],
            )
        if path == "/tw-overnight/api/public-data-status":
            if raw_query:
                raise InvalidPublicRequest(
                    "public data status does not accept query fields"
                )
            return self.server.tw_public_data_status()
        if path == "/tw-overnight/api/summary":
            session_date = self._date_query(raw_query)
            return self.server.cached_local_json(
                cache_key=f"overnight-summary:{session_date or 'latest'}",
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: summarize_tw_status(
                    _response_json(self.server.overnight_status(session_date))
                ),
            )
        if path == "/tw-overnight/api/signals":
            normalized = self._signal_query(raw_query, allow_hide_zero_targets=True)
            query = parse_qs(normalized, keep_blank_values=True)
            token = self.server.content_token("overnight")
            return self.server.cached_paper_json("overnight", source_token=token,
                cache_key=f"overnight-signals:{normalized}:{token}",
                journal_names=("signals.jsonl",),
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: sanitize_tw_signals(
                    build_dashboard_signal_page(
                        state_dir=self.server.repo_root
                        / "artifacts/live/tw_overnight_simulation",
                        session_date=str(query.get("date", [""])[0]) or None,
                        start_date=str(query.get("start_date", [""])[0]) or None,
                        end_date=str(query.get("end_date", [""])[0]) or None,
                        mode=str(query.get("mode", [""])[0]),
                        symbol=str(query.get("symbol", [""])[0]),
                        status=str(query.get("status", ["all"])[0]),
                        hide_zero_targets=query.get("hide_zero_targets", ["0"])[0] == "1",
                        revision_scope=query.get("revision_scope", ["all"])[0],
                        offset=int(query.get("offset", ["0"])[0]),
                        limit=int(query.get("limit", [str(PUBLIC_SIGNAL_LIMIT)])[0]),
                    ), quote_source=self.server.public_quote_source, private_prices=self.server.is_owner,
                ),
            )
        if path == "/tw-overnight/api/positions":
            normalized = self._signal_query(raw_query)
            query = parse_qs(normalized, keep_blank_values=True)
            token = self.server.content_token("overnight")
            return self.server.cached_paper_json("overnight", source_token=token,
                cache_key=f"overnight-positions:{normalized}:{token}",
                projection_only=any(query.get(key, [""])[0] for key in ("date", "start_date", "end_date")),
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: sanitize_tw_positions(
                    build_dashboard_position_page(
                        state_dir=self.server.repo_root
                        / "artifacts/live/tw_overnight_simulation",
                        session_date=str(query.get("date", [""])[0]) or None,
                        start_date=str(query.get("start_date", [""])[0]) or None,
                        end_date=str(query.get("end_date", [""])[0]) or None,
                        mode=str(query.get("mode", [""])[0]),
                        symbol=str(query.get("symbol", [""])[0]),
                        status=str(query.get("status", ["all"])[0]),
                        offset=int(query.get("offset", ["0"])[0]),
                        limit=int(query.get("limit", [str(PUBLIC_SIGNAL_LIMIT)])[0]),
                    ), quote_source=self.server.public_quote_source, private_prices=self.server.is_owner,
                ),
            )
        if path == "/tw-overnight/api/events":
            normalized = self._event_query(raw_query)
            query = parse_qs(normalized, keep_blank_values=True)
            token = self.server.content_token("overnight")
            return self.server.cached_paper_json("overnight", source_token=token,
                cache_key=f"overnight-events:{normalized}:{token}",
                journal_names=("orders.jsonl", "fills.jsonl"),
                ttl_seconds=2.0,
                cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: sanitize_tw_events(
                    build_dashboard_event_page(
                        state_dir=self.server.repo_root
                        / "artifacts/live/tw_overnight_simulation",
                        session_date=str(query.get("date", [""])[0]) or None,
                        start_date=str(query.get("start_date", [""])[0]) or None,
                        end_date=str(query.get("end_date", [""])[0]) or None,
                        mode=str(query.get("mode", [""])[0]),
                        symbol=str(query.get("symbol", [""])[0]),
                        offset=int(query.get("offset", ["0"])[0]),
                        limit=int(query.get("limit", [str(PUBLIC_EVENT_LIMIT)])[0]),
                    ), quote_source=self.server.public_quote_source, private_prices=self.server.is_owner,
                ),
            )
        if path == "/shioaji/api/status":
            return self.server.shioaji_status()
        if path == "/finlab/api/status":
            return self.server.cached_local_json(
                cache_key="finlab-status",
                ttl_seconds=25.0,
                cache_control="no-store",
                stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
                builder=lambda: build_finlab_public_status(self.server.repo_root),
            )
        if path == "/finmind/api/status":
            # A minute producer publishes atomically. Invalidate immediately on
            # its new generation; the normal TTL still coalesces browser reads
            # of the SAME estimate, without scanning a queue or calling APIs.
            estimate_path = self.server.repo_root / 'data_finmind/eta_status.json'
            try:
                estimate_stat = estimate_path.stat()
                estimate_revision = f'{estimate_stat.st_ino}:{estimate_stat.st_mtime_ns}:{estimate_stat.st_size}'
            except OSError:
                estimate_revision = 'unavailable'
            return self.server.cached_local_json(
                cache_key=f"finmind-status:{estimate_revision}",
                ttl_seconds=20.0,
                cache_control="no-store",
                stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
                builder=lambda: build_finmind_public_status(self.server.repo_root),
            )
        if path == "/news/api/status":
            return self.server.cached_local_json(
                cache_key=f"news-status:{news_snapshot_revision(self.server.repo_root)}",
                ttl_seconds=15.0, cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: build_news_public_status(self.server.repo_root),
            )
        if path == "/tej/api/status":
            return self.server.cached_local_json(
                cache_key="tej-status", ttl_seconds=TEJ_STATUS_CACHE_SECONDS, cache_control="no-store",
                stale_grace_seconds=0.0,
                builder=lambda: build_tej_public_status(self.server.repo_root),
            )
        if path == "/tej/api/features":
            filters = self._tej_feature_query(raw_query)
            key = json.dumps(filters, sort_keys=True)
            return self.server.cached_local_json(
                cache_key=f"tej-features:{key}", ttl_seconds=TEJ_STATUS_CACHE_SECONDS, cache_control="no-store",
                stale_grace_seconds=MONITOR_STATUS_STALE_GRACE_SECONDS,
                builder=lambda: build_tej_feature_page(self.server.repo_root, **filters),
            )
        if path == "/openbb/api/status":
            return self.server.openbb_status()
        if path == "/openbb/api/history":
            return self.server.openbb_history(self._history_range_query(raw_query))
        if path == "/data-monitor/api/status":
            return self.server.data_monitor_status()
        if path == "/data-monitor/api/summary":
            return self.server.data_monitor_summary()
        if path == "/data-monitor/api/details":
            return self.server.data_monitor_details()
        if path == "/data-monitor/api/provider":
            return self.server.data_monitor_provider(**self._provider_query(raw_query))
        if path == "/data-monitor/api/ticks":
            return self.server.data_monitor_ticks(**self._tick_query(raw_query))
        if path == "/data-monitor/api/series":
            return self.server.data_monitor_series(**self._series_query(raw_query))
        if path == "/data-monitor/api/storage":
            return self.server.data_monitor_storage()
        if path == "/data-monitor/api/features":
            return self.server.data_monitor_features()
        if path == "/data-monitor/api/features/page":
            return self.server.data_monitor_feature_page(
                **self._feature_page_query(raw_query)
            )
        if path == "/training/api/status":
            from stockagent.live.training_monitor import read_training_monitor_snapshot

            return self.server.cached_local_json(
                cache_key="training-monitor", ttl_seconds=3., cache_control="no-store",
                stale_grace_seconds=0., builder=read_training_monitor_snapshot,
            )
        if path == "/training/api/live":
            from stockagent.live.training_live import read_training_live_snapshot

            return self.server.cached_local_json(
                cache_key="training-live", ttl_seconds=2., cache_control="no-store",
                stale_grace_seconds=0., builder=read_training_live_snapshot,
            )
        if path == "/training/api/live-loss":
            from stockagent.live.training_live import JOB_ID, NODE_ID, read_training_live_loss

            try:
                query = parse_qs(raw_query, keep_blank_values=True, strict_parsing=True, max_num_fields=2)
                if set(query) != {"node", "job"} or any(len(values) != 1 for values in query.values()):
                    raise ValueError("invalid fields")
                node, job_id = query["node"][0], query["job"][0]
                if not NODE_ID.fullmatch(node) or not JOB_ID.fullmatch(job_id):
                    raise ValueError("invalid job identity")
            except ValueError as error:
                raise InvalidPublicRequest("invalid live training query") from error

            def live_loss():
                result = read_training_live_loss(node=node, job_id=job_id)
                if result is None:
                    raise PublicRouteNotFound(path)
                return result

            return self.server.cached_local_json(
                cache_key=f"training-live-loss:{node}:{job_id}", ttl_seconds=2., cache_control="no-store",
                stale_grace_seconds=0., builder=live_loss,
            )
        if path == "/training/api/history":
            from stockagent.live.training_history import read_history_catalog

            return self.server.cached_local_json(
                cache_key="training-history", ttl_seconds=10., cache_control="no-store", stale_grace_seconds=0.,
                builder=lambda: read_history_catalog(include_locations=self.server.audience == "owner"),
            )
        if path == "/training/api/final-folds":
            from stockagent.live.training_final_folds import final_fold_version, read_final_fold_results

            return self.server.cached_local_json(
                cache_key=f"training-final-folds:{final_fold_version()}", ttl_seconds=120., cache_control="no-store",
                stale_grace_seconds=0., builder=lambda: read_final_fold_results(self.server.repo_root),
            )
        if path == "/training/api/experiment":
            from stockagent.live.training_backtest_day import read_training_backtest_day, valid_day
            from stockagent.live.training_experiment import read_experiment
            from stockagent.live.training_history import RUN_KEY
            from stockagent.live.training_live import JOB_ID, NODE_ID
            from stockagent.live.training_monitor import EXPERIMENT_KEY
            from stockagent.live.training_monitor_detail import LEGACY_RUN_KEY

            try:
                query = parse_qs(raw_query, keep_blank_values=True, strict_parsing=True, max_num_fields=4)
                if set(query) - {"run", "node", "job", "fold", "date", "revision"} or any(len(values) != 1 for values in query.values()):
                    raise ValueError("invalid fields")
                run, node, job_id = (query.get(key, [None])[0] for key in ("run", "node", "job"))
                if run is not None:
                    if node is not None or job_id is not None or not any(key.fullmatch(run) for key in (RUN_KEY, EXPERIMENT_KEY, LEGACY_RUN_KEY)):
                        raise ValueError("invalid experiment identity")
                elif not (node and job_id and NODE_ID.fullmatch(node) and JOB_ID.fullmatch(job_id)):
                    raise ValueError("invalid job identity")
                fold_text = query.get("fold", [None])[0]
                fold = int(fold_text) if fold_text is not None and re.fullmatch(r"0|[1-9][0-9]{0,2}", fold_text) else None
                if fold_text is not None and fold is None:
                    raise ValueError("invalid fold")
                day = query.get("date", [None])[0]
                revision = query.get("revision", [""])[0]
                if ("revision" in query or day is not None) and (
                        run is None or fold is None or not valid_day(day) or not re.fullmatch(r"[0-9a-f]{64}", revision)):
                    raise ValueError("invalid backtest day")
            except ValueError as error:
                raise InvalidPublicRequest("invalid training experiment query") from error

            def experiment():
                try:
                    if day is None:
                        result = read_experiment(run, fold, node=node, job_id=job_id, include_locations=self.server.audience == "owner")
                    else:
                        source = run
                        if EXPERIMENT_KEY.fullmatch(run):
                            selection = read_experiment(run, fold)
                            source = selection["view"].get("backtest_run") if selection else None
                        result = read_training_backtest_day(source, fold, day, revision, repo=self.server.repo_root) if source else None
                        if result:
                            result = {**result, "run": run}
                except ValueError as error:
                    raise InvalidPublicRequest("unknown training experiment or fold") from error
                if result is None:
                    raise PublicRouteNotFound(path)
                return result

            return self.server.cached_local_json(
                cache_key=f"training-experiment:{run}:{node}:{job_id}:{fold}:{day}:{revision}", ttl_seconds=3., cache_control="no-store",
                stale_grace_seconds=0., builder=experiment,
            )
        if path == "/traffic/api/status":
            payload = self.server.traffic_observer.snapshot(
                exclude_current_request=True
            )
            payload["cache"].update(self.server.cache_residency())
            payload["daily_incremental"] = {
                "scope": "current_process_observations_not_live_readiness",
                "source_snapshots": json_snapshot_metrics(),
                "history_projections": {
                    name: history_projection_work(self.server.repo_root / "artifacts/live" / root)
                    for name, root in (("tw-day-trade", "tw_day_trade_simulation"),
                                       ("tw-overnight", "tw_overnight_simulation"))
                },
            }
            payload["definitions"]["daily_incremental"] = (
                "來源解碼／重用計數與最近逐日投影的重建、載入及合併耗時；"
                "計數隨程序重啟歸零，空物件表示尚未觀察。這不是資料完整或即時就緒證明。"
            )
            payload["definitions"]["cache_resident_bytes"] = (
                "程序內 JSON 回應快取目前保留的原始與 gzip body；不含靜態資源、"
                "Python 物件與作業系統頁面快取。"
            )
            payload["definitions"]["cache_capacity"] = (
                "JSON 回應快取同時受筆數與 body bytes 約束；先到任一上限即按"
                "最近最少使用順序淘汰。"
            )
            body = (
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                + "\n"
            ).encode("utf-8")
            return _prepared(
                body,
                content_type="application/json; charset=utf-8",
                cache_control="no-store",
            )
        if path == "/traffic/api/history":
            range_key = self._traffic_history_query(raw_query)
            return self.server.cached_local_json(
                cache_key=f"traffic-history:{range_key}",
                ttl_seconds=55.0,
                cache_control="no-store",
                stale_grace_seconds=120.0,
                builder=lambda: self.server.traffic_observer.history_snapshot(
                    range_key
                ),
            )
        raise PublicRouteNotFound(path)

    def _stream_updates(self, topic: str, *, head_only: bool, include_status: bool = False,
                        publication_notifications: bool = False) -> None:
        # Legacy small notifications retain identity. Opt-in full-status
        # streams can negotiate gzip, but EVERY event must be sync-flushed;
        # ordinary buffered whole-response compression would strand the UI.
        encoding = _preferred_encoding(
            ",".join(self.headers.get_all("Accept-Encoding", [])),
            gzip_available=include_status,
        )
        if encoding is None:
            self._send_json(
                HTTPStatus.NOT_ACCEPTABLE,
                {"error": "no_acceptable_content_encoding"},
                head_only=head_only,
            )
            return
        hub = self.server.update_hub
        if not head_only and not hub.acquire(topic):
            self._send_json(
                HTTPStatus.SERVICE_UNAVAILABLE,
                {"error": "update_stream_capacity"},
                head_only=False,
            )
            return
        self.close_connection = True
        compressor = None
        try:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store, no-transform")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Vary", "Accept-Encoding")
            if encoding == "gzip":
                self.send_header("Content-Encoding", "gzip")
            self._security_headers()
            self.end_headers()
            if head_only:
                return
            self.connection.settimeout(5.0)  # slow consumers cannot pin writers
            if encoding == "gzip":
                compressor = zlib.compressobj(level=1, wbits=16 + zlib.MAX_WBITS)

            def send_event(frame):
                wire = (compressor.compress(frame) + compressor.flush(zlib.Z_SYNC_FLUSH)
                        if compressor is not None else frame)
                self.wfile.write(wire)
                self.wfile.flush()
                self._response_body_bytes += len(wire)

            version = -1
            last_status_body = None
            last_status_identity = None
            last_notification = None
            while not hub.closed:
                current = hub.wait(topic, version)
                if hub.closed:
                    break
                if publication_notifications:
                    payload = _response_json(self.server.tw_execution_notification())
                    identity = tuple(payload.get(key) for key in (
                        'server_generation','signal_revision','execution_revision','valuation_revision','session_date'))
                    if identity != last_notification:
                        frame = b'event: revision\ndata: ' + json.dumps(payload,separators=(',',':')).encode() + b'\n\n'
                        last_notification = identity
                    else:
                        frame = b': heartbeat\n\n'
                    version = current
                elif current != version:
                    revision = (
                        self.server.tw_revision()
                        if topic == "tw"
                        else self.server.overnight_revision()
                    )
                    payload = _response_json(revision)
                    payload["view_generation"] = current
                    payload["status_stream_contract"] = "verified_compact_status_v1"
                    frame = (
                        b"event: revision\ndata: "
                        + json.dumps(
                            payload, ensure_ascii=False, separators=(",", ":")
                        ).encode()
                        + b"\n\n"
                    )
                    version = current
                else:
                    frame = b": heartbeat\n\n"
                send_event(frame)
                if not hasattr(self, "_stream_first_frame_ms"):
                    self._stream_first_frame_ms = (
                        time.perf_counter_ns() - self._request_started_ns
                    ) / 1_000_000
                status_identity = (tuple(payload.get(key) for key in
                    ("revision_token", "engine_generation", "content_revision"))
                    if not frame.startswith(b":") else None)
                if (include_status and current == version and status_identity is not None
                        and status_identity != last_status_identity):
                    # Reuse the SAME public/owner-scoped, sanitized status
                    # builder and its coalesced cache. The hint is flushed
                    # first; a cold build never holds a writer or hub lock.
                    try:
                        status = (self.server.tw_status() if topic == "tw"
                                  else self.server.overnight_status())
                    except (OSError, ValueError):
                        # A normal append-before-commit race must not tear
                        # down the established stream and add a reconnect RTT.
                        # No status is claimed; the next source/ready event
                        # retries, with ordinary polling still independent.
                        self.server._cache_observation("sse_status_unavailable")
                        continue
                    status_sync = _response_json(status).get("service_sync") or {}
                    latest = _response_json(self.server.tw_revision() if topic == "tw"
                                            else self.server.overnight_revision())
                    if status.body != last_status_body and all(status_sync.get(key) == payload.get(key) == latest.get(key)
                           for key in ("revision_token", "engine_generation", "content_revision")):
                        # EventSource joins data lines with LF. Prepared JSON
                        # bytes retain the ordinary API's exact wire values.
                        status_frame = b"event: status\ndata: " + status.body.replace(b"\n", b"\ndata: ") + b"\n\n"
                        send_event(status_frame)
                        last_status_body = status.body
                        # Engine/Discord heartbeat changes are already in the
                        # compact revision hint. Do not rebuild and transmit a
                        # large status merely because its age/heartbeat differs.
                        # Only a successfully verified push acknowledges this
                        # identity; a failed/stale build must retry on readiness.
                        last_status_identity = status_identity
        except (OSError, ValueError):
            # Disconnects/timeouts and transient invalid source receipts close
            # the stream; the browser reconnects and keeps its polling fallback.
            pass
        finally:
            if compressor is not None:
                try:
                    trailer = compressor.flush(zlib.Z_FINISH)
                    self.wfile.write(trailer)
                    self.wfile.flush()
                    self._response_body_bytes += len(trailer)
                except (OSError, ValueError):
                    pass  # a disconnected stream still releases admission
            if not head_only:
                hub.release()

    def _handle(self, *, head_only: bool) -> None:
        # Public GET/HEAD routes have no request-body contract. Reject bodies
        # and ambiguous framing without consuming or reinterpreting their bytes.
        lengths = self.headers.get_all("Content-Length", [])
        if self.headers.get("Transfer-Encoding") is not None or (
            lengths
            and (len(lengths) != 1 or re.fullmatch(r"0+", lengths[0].strip()) is None)
        ):
            self.close_connection = True
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "request_body_not_supported"},
                head_only=head_only,
            )
            return
        if len(self.path.encode("utf-8", errors="ignore")) > MAX_REQUEST_TARGET_BYTES:
            self._send_json(
                HTTPStatus.REQUEST_URI_TOO_LONG,
                {"error": "request_target_too_long"},
                head_only=head_only,
            )
            return
        try:
            parsed = urlparse(self.path)
        except ValueError:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "invalid_request"},
                head_only=head_only,
            )
            return
        path = parsed.path
        if not permitted_path(path, audience=self.server.audience):
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "access_denied"}, head_only=head_only, cache_control="no-store")
            return
        # Same /24 as the owner is not the individual owner. Gate before
        # projection, cache lookup, conditional responses and HEAD alike.
        if path in PERSONAL_RESEARCH_ROUTES and not personal_research_reader(
                    audience=self.server.audience, peer=self.client_address[0], headers=self.headers):
            self._send_json(HTTPStatus.FORBIDDEN, {"error":"personal_research_denied"}, head_only=head_only,
                            cache_control="no-store")
            return
        if path in {
            "/taifex",
            "/tw-day-trade",
            "/tw-overnight",
            "/shioaji",
            "/finlab",
            "/finmind",
            "/news",
            "/tej",
            "/openbb",
            "/data-monitor",
            "/training",
            "/traffic",
        }:
            self._redirect(f"{path}/", head_only=head_only)
            return
        if path == "/healthz":
            self._send_json(
                HTTPStatus.OK,
                {"health": "ok"},
                head_only=head_only,
                cache_control="no-store",
            )
            return
        if path == "/favicon.ico":
            self.send_response(HTTPStatus.NO_CONTENT)
            self.send_header("Content-Length", "0")
            self.send_header("Cache-Control", "public, max-age=86400")
            self._security_headers()
            self.end_headers()
            return

        is_api = "/api/" in path
        if path in {"/tw-day-trade/api/updates", "/tw-overnight/api/updates"}:
            notifications = path.startswith('/tw-day-trade/') and parsed.query == 'notifications=1'
            if parsed.query not in {"", "status=1"} and not notifications:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "invalid_request"},
                    head_only=head_only,
                )
            else:
                self._stream_updates(
                    'tw-notices' if notifications else "tw" if path.startswith("/tw-day-trade/") else "overnight",
                    head_only=head_only,
                    include_status=parsed.query == "status=1",
                    **({'publication_notifications':True} if notifications else {}),
                )
            return
        if is_api:
            try:
                response = self._api_response(path, parsed.query)
            except PublicRouteNotFound:
                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": "not_found"},
                    head_only=head_only,
                )
                return
            except InvalidPublicRequest:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "invalid_request"},
                    head_only=head_only,
                )
                return
            except DashboardSessionUnavailable:
                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {"health": "waiting", "error": "session_unavailable", "data_complete": False},
                    head_only=head_only,
                )
                return
            except Exception as error:
                # Public payload builders must fail closed.  Log only the
                # exception class so paths, records, and upstream text never
                # become an accidental public-service side channel.
                sys.stderr.write(
                    "public-dashboard api_failure "
                    f"path={path} error={type(error).__name__}\n"
                )
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"health": "unavailable", "error": "temporarily_unavailable"},
                    head_only=head_only,
                )
                return
            self._send_prepared(HTTPStatus.OK, response, head_only=head_only)
            return

        try:
            response = self._static_response(path)
        except DashboardSnapshotChanged:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "asset_version_changing"}, head_only=head_only)
            return
        except OSError:
            response = None
        if response is None:
            self._send_json(
                HTTPStatus.NOT_FOUND,
                {"error": "not_found"},
                head_only=head_only,
            )
            return
        name = path.lstrip("/")
        if path.startswith(("/tw-day-trade/","/tw-overnight/")):
            name = path.split("/", 2)[2]
            guard = name in TW_LOCAL_ASSETS
        else:
            guard = name in TW_SHARED_ASSETS
        if guard and response.cache_control == IMMUTABLE_ASSET_CACHE_CONTROL:
            if parsed.query != "v=" + tw_asset_version(name, response.etag):
                # A stale template or bookmarked URL may fetch today's file,
                # but must never store its bytes under yesterday's immutable key.
                response = replace(response, cache_control="no-store")
        self._send_prepared(HTTPStatus.OK, response, head_only=head_only)

    def _observe_request(self, callback: Callable[[], None]) -> None:
        try:
            path = urlparse(self.path).path
        except ValueError:
            path = (
                "<invalid>"  # _handle returns a sanitized 400; keep telemetry bounded.
            )
        self._request_started_ns = time.perf_counter_ns()
        self.server.request_metrics.current = {
            "cache": set(),
            "cache_wait_ms": 0.0,
            "build_ms": 0.0,
            "write_ms": 0.0,
            "depth": 0,
        }
        self.__dict__.pop("_stream_first_frame_ms", None)
        self._response_status = int(HTTPStatus.INTERNAL_SERVER_ERROR)
        self._response_body_bytes = 0
        observed = self.server.traffic_observer.request_started(path)
        try:
            callback()
        finally:
            # An SSE connection's lifetime is not an HTTP response latency.
            elapsed_ms = getattr(self, "_stream_first_frame_ms", None)
            if elapsed_ms is None:
                elapsed_ms = (
                    time.perf_counter_ns() - self._request_started_ns
                ) / 1_000_000
            metrics = getattr(self.server.request_metrics, "current", None) or {}
            cache_wait_ms = max(0.0, float(metrics.get("cache_wait_ms") or 0.0))
            build_ms = max(0.0, float(metrics.get("build_ms") or 0.0))
            write_ms = max(0.0, float(metrics.get("write_ms") or 0.0))
            phase_durations_ms = {
                "cache_wait": cache_wait_ms,
                "build": build_ms,
                "write": write_ms,
                "other": max(
                    0.0,
                    float(elapsed_ms) - cache_wait_ms - build_ms - write_ms,
                ),
            }
            self.server.request_metrics.current = None
            self.server.traffic_observer.request_finished(
                observed=observed,
                path=path,
                status=self._response_status,
                latency_ms=elapsed_ms,
                response_body_bytes=self._response_body_bytes,
                phase_durations_ms=phase_durations_ms,
            )

    def do_GET(self) -> None:  # noqa: N802
        self._observe_request(lambda: self._handle(head_only=False))

    def do_HEAD(self) -> None:  # noqa: N802
        self._observe_request(lambda: self._handle(head_only=True))

    def _method_not_allowed(self) -> None:
        # Do not parse an unread POST/chunked body as a new keep-alive request.
        self.close_connection = True
        body = b'{"error":"method_not_allowed"}\n'
        self.send_response(HTTPStatus.METHOD_NOT_ALLOWED)
        self.send_header("Allow", "GET, HEAD")
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self._security_headers()
        self.end_headers()
        self._write_body(body)

    def _observe_method_not_allowed(self) -> None:
        self._observe_request(self._method_not_allowed)

    do_POST = _observe_method_not_allowed
    do_PUT = _observe_method_not_allowed
    do_PATCH = _observe_method_not_allowed
    do_DELETE = _observe_method_not_allowed
    do_OPTIONS = _observe_method_not_allowed
    do_TRACE = _observe_method_not_allowed

    def log_message(self, format: str, *args: object) -> None:
        # Caddy owns the durable access log.  Avoid a second synchronous log
        # write on the latency-critical Python response path.
        return


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8770)
    parser.add_argument("--owner-port", type=int, default=0,
                        help="optional separate loopback-only owner listener; never selected by HTTP identity headers")
    parser.add_argument("--member-port", type=int, default=0,
                        help="optional loopback-only full-site listener with public quote policy")
    parser.add_argument(
        "--public-static-root",
        type=Path,
        default=Path("services/public_dashboards"),
    )
    parser.add_argument(
        "--taifex-static-root", type=Path, default=Path("services/taifex_dashboard")
    )
    parser.add_argument(
        "--tw-static-root",
        type=Path,
        default=Path("services/tw_day_trade_dashboard"),
    )
    parser.add_argument(
        "--overnight-static-root",
        type=Path,
        default=Path("services/tw_day_trade_dashboard"),
    )
    parser.add_argument(
        "--shioaji-static-root",
        type=Path,
        default=Path("services/shioaji_api_dashboard"),
    )
    parser.add_argument(
        "--finlab-static-root",
        type=Path,
        default=Path("services/finlab_dashboard"),
    )
    parser.add_argument(
        "--finmind-static-root",
        type=Path,
        default=Path("services/finmind_dashboard"),
    )
    parser.add_argument("--tej-static-root", type=Path, default=Path("services/tej_dashboard"))
    parser.add_argument("--news-static-root", type=Path, default=Path("services/news_dashboard"))
    parser.add_argument(
        "--openbb-static-root",
        type=Path,
        default=Path("services/openbb_archive_dashboard"),
    )
    parser.add_argument(
        "--data-monitor-static-root",
        type=Path,
        default=Path("services/data_monitor_dashboard"),
    )
    parser.add_argument(
        "--traffic-static-root",
        type=Path,
        default=Path("services/traffic_dashboard"),
    )
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--taifex-upstream", default="http://127.0.0.1:8765")
    parser.add_argument("--tw-upstream", default="http://127.0.0.1:8766")
    parser.add_argument(
        "--traffic-history-root",
        type=Path,
        default=Path(
            os.environ.get(
                "STOCKAGENT_DASHBOARD_PERFORMANCE_DIR",
                "/var/lib/stockagent-public-dashboards/performance",
            )
        ),
        help="private append-only directory for anonymous minute timing aggregates",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    verified_code_version = None
    verified_ui_root = None
    verified_ui_version = None
    if os.environ.get("STOCKAGENT_PUBLIC_PINNED_SOURCE") == "1":
        from stockagent.live.service_code_release import verify_startup_namespace
        proof = verify_startup_namespace(Path(args.repo_root).resolve(), role="public")
        verified_code_version = public_release_version(proof["source_sha256"], proof.get("public_ui_sha256"))
        if proof.get("public_ui_root"):
            verified_ui_root = Path(proof["public_ui_root"])
            verified_ui_version = proof["public_ui_sha256"]
    if not 1 <= int(args.port) <= 65_535:
        raise ValueError("port must be between 1 and 65535")
    if args.owner_port and (not 1 <= args.owner_port <= 65_535 or args.owner_port == args.port):
        raise ValueError("owner port must be valid and distinct")
    if args.member_port and (not 1 <= args.member_port <= 65_535
                             or args.member_port in {args.port, args.owner_port}):
        raise ValueError("member port must be valid and distinct")
    server_options = dict(
        public_static_root=Path(args.public_static_root),
        taifex_static_root=Path(args.taifex_static_root),
        tw_static_root=Path(args.tw_static_root),
        overnight_static_root=Path(args.overnight_static_root),
        shioaji_static_root=Path(args.shioaji_static_root),
        finlab_static_root=Path(args.finlab_static_root),
        finmind_static_root=Path(args.finmind_static_root),
        news_static_root=Path(args.news_static_root),
        tej_static_root=Path(args.tej_static_root),
        openbb_static_root=Path(args.openbb_static_root),
        data_monitor_static_root=Path(args.data_monitor_static_root),
        traffic_static_root=Path(args.traffic_static_root),
        repo_root=Path(args.repo_root),
        verified_code_version=verified_code_version,
        verified_ui_root=verified_ui_root,
        verified_ui_version=verified_ui_version,
        taifex_upstream=str(args.taifex_upstream),
        tw_upstream=str(args.tw_upstream),
        traffic_history_root=Path(args.traffic_history_root),
    )
    server = PublicDashboardServer((str(args.host), int(args.port)), **server_options)
    owner_server = None
    if args.owner_port:
        owner_server = PublicDashboardServer(("127.0.0.1", args.owner_port), **server_options,
                                              audience="owner", traffic_observer=server.traffic_observer)
        threading.Thread(target=owner_server.serve_forever, name="owner-dashboard-listener", daemon=True).start()
    member_server = None
    if args.member_port:
        member_server = PublicDashboardServer(("127.0.0.1", args.member_port), **server_options,
                                               audience="member", traffic_observer=server.traffic_observer)
        threading.Thread(target=member_server.serve_forever, name="member-dashboard-listener", daemon=True).start()
    # Prepare expensive, audience-specific responses on demand. Starting all
    # three summary builders plus private history scans here competes with the
    # first clients and warms different caches; the HTTP paths already coalesce
    # matching requests and reuse their version-checked source projections.
    print(
        f"[public-dashboards] listening=http://{args.host}:{args.port} "
        "upstreams=localhost-only",
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        if member_server is not None:
            member_server.shutdown()
            member_server.server_close()
        if owner_server is not None:
            owner_server.shutdown()
            owner_server.server_close()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
