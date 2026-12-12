"""Sanitized, read-only projections for the long-running OpenBB archive.

The full archive monitor is intentionally expensive and can be stale while a
new audit is running.  Public health therefore comes from two independent
facts: live process/activity evidence and the latest complete manifest scan.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any, Mapping


OPENBB_PUBLIC_SCHEMA_VERSION = 1
FULL_SNAPSHOT_STALE_SECONDS = 30 * 60
PROCESS_ACTIVITY_STALE_SECONDS = 10 * 60
MAX_JSON_BYTES = 8 * 1024 * 1024
MAX_HISTORY_ROWS = 50_000
_SAFE_NAME = re.compile(r"^[a-z0-9_][a-z0-9_.-]{0,63}$")


@dataclass
class _HistoryFileCache:
    device: int
    inode: int
    offset: int = 0
    size: int = 0
    mtime_ns: int = 0
    ctime_ns: int = 0
    prefix_sha256: str = ""
    parsed_rows: int = 0
    prefix_verified_bytes: int = 0
    rows: deque[dict[str, Any]] = field(
        default_factory=lambda: deque(maxlen=MAX_HISTORY_ROWS)
    )


_HISTORY_CACHE_LOCK = threading.Lock()
_HISTORY_FILE_CACHE: dict[Path, _HistoryFileCache] = {}

_ALERT_MESSAGES = {
    "accepted_progress_stalled": "近期沒有新增已接受任務，下載可能正受配額或上游限制。",
    "disk_space_low": "可用磁碟空間低於安全門檻，封存程序會停止以保護資料。",
    "downloader_inactive": "下載程序目前未執行。",
    "endpoints_without_accepted_data": "仍有端點尚未產生成功資料或權威空結果。",
    "high_attempt_tasks": "部分任務曾重試過多；具期限者已隔離，期限到達後才會重新排程。",
    "non_authoritative_terminal_unavailable": "部分終止任務缺少足夠證據，不能計為完整封存。",
    "permanent_provider_outcomes": "部分供應商回應被分類為永久結果，需要持續稽核。",
    "provider_progress_stalled": "仍有待辦的供應商近期沒有新增已接受任務。",
    "provider_quota_completion_floor": "供應商配額形成完成時間下限，提高並行度無法消除。",
    "provider_quota_deferred": "部分任務正等待供應商配額或速率限制解除。",
    "repair_queue_tasks": "部分固定資源的上游錯誤已退出主排程，保留給稍後的明確修復批次。",
    "systematic_retryable_failures": "多個可重試任務呈現相同失敗型態。",
    "unproven_terminal_unavailable": "部分不可用任務缺少可驗證的權限或能力證據。",
}


def _read_json_object(path: Path) -> dict[str, Any]:
    from stockagent.live.dashboard_updates import read_json_snapshot
    value = read_json_snapshot(path, max_bytes=MAX_JSON_BYTES)
    return value if isinstance(value, dict) else {}


def _datetime(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _age_seconds(value: Any, now: datetime) -> float | None:
    parsed = _datetime(value)
    if parsed is None:
        return None
    return round(max(0.0, (now - parsed).total_seconds()), 3)


def _finite(value: Any, default: float | None = None) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if math.isfinite(result) else default


def _integer(value: Any, default: int = 0) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError, OverflowError):
        return default


def _name(value: Any) -> str | None:
    normalized = str(value or "").strip().lower()
    return normalized if _SAFE_NAME.fullmatch(normalized) else None


def _safe_phase(value: Any) -> str:
    normalized = str(value or "unknown").strip().lower()
    return normalized if _SAFE_NAME.fullmatch(normalized) else "unknown"


def _pid_alive(pid_path: Path, expected_fragments: tuple[str, ...]) -> bool:
    try:
        pid = int(pid_path.read_text(encoding="utf-8").strip())
        if pid <= 1:
            return False
        command = (
            (Path("/proc") / str(pid) / "cmdline")
            .read_bytes()
            .replace(b"\0", b" ")
            .decode("utf-8", errors="replace")
        )
        os.kill(pid, 0)
    except (
        FileNotFoundError,
        PermissionError,
        ProcessLookupError,
        OSError,
        ValueError,
    ):
        return False
    return any(fragment in command for fragment in expected_fragments)


def _activity_timestamp(
    state_dir: Path,
    scheduler: Mapping[str, Any],
    downloader_phase: Mapping[str, Any],
) -> datetime | None:
    candidates: list[datetime] = []
    for source in (scheduler, downloader_phase):
        updated_at = _datetime(source.get("updated_at"))
        if updated_at is not None:
            candidates.append(updated_at)
    for path in (
        state_dir / "provider_scheduler.json",
        state_dir.parent / "logs" / "supervisor.log",
    ):
        try:
            candidates.append(datetime.fromtimestamp(path.stat().st_mtime, tz=UTC))
        except OSError:
            continue
    return max(candidates) if candidates else None


def project_openbb_history_row(status: Mapping[str, Any]) -> dict[str, Any]:
    """Project one expensive monitor result into a compact public trend row."""

    checked_at = _datetime(status.get("checked_at"))
    if checked_at is None:
        return {}
    total = _integer(status.get("total_tasks"))
    accepted = _integer(status.get("accepted_tasks"))
    resolved = _integer(status.get("resolved_tasks"))
    unresolved = _integer(status.get("unresolved_tasks"))
    unavailable = _integer(status.get("unavailable_tasks"))
    return {
        "checked_at": checked_at.isoformat(),
        "completion_percent": round(
            _finite(status.get("completion_percent"), 0.0) or 0.0, 6
        ),
        "accepted_tasks": accepted,
        "total_tasks": total,
        "resolved_tasks": resolved,
        "unresolved_tasks": unresolved,
        "retryable_tasks": _integer(status.get("retryable_tasks")),
        "unavailable_tasks": unavailable,
        "accepted_percent": round(100.0 * accepted / total, 6) if total else 0.0,
        "resolved_percent": round(100.0 * resolved / total, 6) if total else 0.0,
        "unresolved_percent": round(100.0 * unresolved / total, 6) if total else 0.0,
        "success_rows": _integer(status.get("success_rows")),
        "accepted_tasks_last_15m": _integer(status.get("accepted_tasks_last_15m")),
        "tasks_per_minute_last_15m": round(
            _finite(status.get("tasks_per_minute_last_15m"), 0.0) or 0.0, 6
        ),
        "health": _safe_phase(status.get("health")),
        "complete": bool(status.get("complete")),
    }


def _category_rows(snapshot: Mapping[str, Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    source = snapshot.get("category_progress")
    if not isinstance(source, list):
        return result
    for raw in source:
        if not isinstance(raw, Mapping):
            continue
        category = _name(raw.get("category"))
        if category is None:
            continue
        total_tasks = _integer(raw.get("total_tasks"))
        accepted_tasks = _integer(raw.get("accepted_tasks"))
        result.append(
            {
                "category": category,
                "completion_percent": round(
                    _finite(raw.get("completion_percent"), 0.0) or 0.0, 6
                ),
                "accepted_tasks": accepted_tasks,
                "total_tasks": total_tasks,
                "missing_tasks": max(0, total_tasks - accepted_tasks),
                "unresolved_tasks": _integer(raw.get("unresolved_tasks")),
                "unavailable_tasks": _integer(raw.get("unavailable_tasks")),
                "success_rows": _integer(raw.get("success_rows")),
            }
        )
    return sorted(result, key=lambda row: (-row["missing_tasks"], row["category"]))


def _provider_rows(
    snapshot: Mapping[str, Any], scheduler: Mapping[str, Any], now: datetime
) -> list[dict[str, Any]]:
    progress_by_name: dict[str, Mapping[str, Any]] = {}
    for raw in snapshot.get("provider_progress", []):
        if isinstance(raw, Mapping) and (provider := _name(raw.get("provider"))):
            progress_by_name[provider] = raw
    eta_by_name: dict[str, Mapping[str, Any]] = {}
    for raw in snapshot.get("provider_eta_projections", []):
        if isinstance(raw, Mapping) and (provider := _name(raw.get("provider"))):
            eta_by_name[provider] = raw
    scheduler_providers = scheduler.get("providers")
    if not isinstance(scheduler_providers, Mapping):
        scheduler_providers = {}
    cooldowns = snapshot.get("active_provider_cooldowns")
    if not isinstance(cooldowns, Mapping):
        cooldowns = {}

    names = sorted(set(progress_by_name) | set(eta_by_name))
    result: list[dict[str, Any]] = []
    for provider in names:
        progress = progress_by_name.get(provider, {})
        eta = eta_by_name.get(provider, {})
        runtime = scheduler_providers.get(provider, {})
        runtime = runtime if isinstance(runtime, Mapping) else {}
        cooldown = cooldowns.get(provider, {})
        cooldown = cooldown if isinstance(cooldown, Mapping) else {}
        cooldown_until = _datetime(cooldown.get("until"))
        cooldown_active = bool(
            runtime.get("cooldown")
            or (cooldown_until is not None and cooldown_until > now)
        )
        result.append(
            {
                "provider": provider,
                "accepted_tasks": _integer(progress.get("accepted_tasks")),
                "success_rows": _integer(progress.get("rows")),
                "eligible_backlog_tasks": _integer(eta.get("eligible_backlog_tasks")),
                "exclusive_backlog_tasks": _integer(eta.get("exclusive_backlog_tasks")),
                "recent_tasks_per_minute": round(
                    _finite(eta.get("recent_tasks_per_minute"), 0.0) or 0.0, 6
                ),
                "requests_per_second": round(
                    _finite(
                        runtime.get("requests_per_second"),
                        _finite(eta.get("requests_per_second"), 0.0),
                    )
                    or 0.0,
                    6,
                ),
                "configured_concurrency": _integer(
                    runtime.get("execution_limit", eta.get("configured_concurrency"))
                ),
                "active": _integer(runtime.get("active")),
                "cooldown": cooldown_active,
                "cooldown_until": (
                    cooldown_until.isoformat()
                    if cooldown_active and cooldown_until is not None
                    else None
                ),
                "cooldown_kind": _safe_phase(cooldown.get("kind"))
                if cooldown_active
                else None,
            }
        )
    return sorted(
        result,
        key=lambda row: (
            -row["eligible_backlog_tasks"],
            -row["accepted_tasks"],
            row["provider"],
        ),
    )


def _public_alerts(snapshot: Mapping[str, Any]) -> list[dict[str, str]]:
    result: list[dict[str, str]] = []
    raw_alerts = snapshot.get("alerts")
    if not isinstance(raw_alerts, list):
        return result
    for raw in raw_alerts[:50]:
        if not isinstance(raw, Mapping):
            continue
        code = _name(raw.get("code"))
        if code is None:
            continue
        severity = str(raw.get("severity") or "warning").lower()
        if severity not in {"info", "warning", "critical"}:
            severity = "warning"
        result.append(
            {
                "severity": severity,
                "code": code,
                "message": _ALERT_MESSAGES.get(
                    code, "偵測到需要檢查的資料完整性條件。"
                ),
            }
        )
    return result


def build_openbb_public_status(
    repo_root: Path, *, now: datetime | None = None
) -> dict[str, Any]:
    """Build a fail-closed public snapshot without exposing raw errors or IDs."""

    current = (now or datetime.now(UTC)).astimezone(UTC)
    output_dir = Path(repo_root) / "data_openBB"
    state_dir = output_dir / "_state"
    snapshot = _read_json_object(state_dir / "monitor_latest.json")
    scheduler = _read_json_object(state_dir / "provider_scheduler.json")
    downloader_phase = _read_json_object(state_dir / "downloader_phase.json")
    l1_compaction = _read_json_object(state_dir / "l1_compaction_latest.json")
    fred_status = next((row for row in (l1_compaction.get('endpoint_status') or [])
                        if isinstance(row, Mapping) and row.get('endpoint') == 'economy.fred_series'
                        and row.get('query_view_state') == 'published'), {})
    fred_previous = l1_compaction.get('fred_previous_publication')
    fred_previous = fred_previous if isinstance(fred_previous, Mapping) else {}
    previous_publication = _datetime(fred_previous.get('at_utc'))
    view_actions = l1_compaction.get("view_endpoint_actions")
    fred_action = view_actions.get("economy.fred_series") if isinstance(view_actions, Mapping) else None
    raw_deferred_query_views = l1_compaction.get("deferred_query_views")
    deferred_query_views = (
        {
            str(endpoint): str(reason)
            for endpoint, reason in raw_deferred_query_views.items()
            if _SAFE_NAME.fullmatch(str(endpoint))
        }
        if isinstance(raw_deferred_query_views, Mapping)
        else {}
    )
    snapshot_age = _age_seconds(snapshot.get("checked_at"), current)
    scheduler_updated_at = _datetime(scheduler.get("updated_at"))
    phase_updated_at = _datetime(downloader_phase.get("updated_at"))
    scheduler_age = _age_seconds(scheduler_updated_at, current)
    phase_age = _age_seconds(phase_updated_at, current)
    scheduler_current = (
        scheduler_age is not None and scheduler_age <= PROCESS_ACTIVITY_STALE_SECONDS
    )
    phase_current = (
        phase_age is not None and phase_age <= PROCESS_ACTIVITY_STALE_SECONDS
    )
    snapshot_state = (
        "missing"
        if snapshot_age is None
        else "current"
        if snapshot_age <= FULL_SNAPSHOT_STALE_SECONDS
        else "stale"
    )

    supervisor_alive = _pid_alive(
        state_dir / "supervisor.pid", ("run_openbb_archive_supervisor.sh",)
    )
    downloader_alive = _pid_alive(
        state_dir / "downloader.pid",
        (
            "downloader.run_openbb_archive",
            "downloader/download_openbb_archive.py",
            "run_openbb_archive.py",
        ),
    )
    activity_at = _activity_timestamp(state_dir, scheduler, downloader_phase)
    activity_age = _age_seconds(
        activity_at.isoformat() if activity_at else None, current
    )
    # A downloader phase can remain "download" for hours while the scheduler
    # reports a more recent, legitimate provider cooldown. Prefer the newest
    # fresh evidence instead of always privileging the phase file.
    if scheduler_current and scheduler_updated_at is not None and (
        not phase_current
        or phase_updated_at is None
        or scheduler_updated_at > phase_updated_at
    ):
        phase = _safe_phase(scheduler.get("phase"))
    elif phase_current:
        phase = _safe_phase(downloader_phase.get("phase"))
    else:
        phase = "initializing" if supervisor_alive or downloader_alive else "unknown"
    waiting = phase == "waiting" and scheduler_current
    wait_reason = _safe_phase(scheduler.get("wait_reason")) if waiting else None
    wait_until = _datetime(scheduler.get("wait_until")) if waiting else None
    complete = bool(snapshot.get("complete"))
    if complete:
        health = "complete"
    elif supervisor_alive and downloader_alive:
        health = (
            ("waiting" if waiting else "active")
            if activity_age is not None
            and activity_age <= PROCESS_ACTIVITY_STALE_SECONDS
            else "degraded"
        )
    elif supervisor_alive:
        health = (
            "starting"
            if activity_age is not None
            and activity_age <= PROCESS_ACTIVITY_STALE_SECONDS
            else "degraded"
        )
    else:
        health = "stopped"

    total = _integer(snapshot.get("total_tasks"))
    accepted = _integer(snapshot.get("accepted_tasks"))
    archive_end = snapshot.get("archive_end_date")
    try:
        archive_end = datetime.fromisoformat(str(archive_end)).date().isoformat()
    except (TypeError, ValueError):
        archive_end = None
    status_counts = snapshot.get("status_counts")
    if not isinstance(status_counts, Mapping):
        status_counts = {}
    disk_free = None
    try:
        disk_free = shutil.disk_usage(output_dir).free
    except OSError:
        pass
    min_free = _integer(snapshot.get("min_free_bytes"), 100 * 1024**3)
    retry_deferred = _integer(snapshot.get("pending_retry_deferred"))
    next_task_retry_at = snapshot.get("next_task_retry_at")
    if scheduler_current and "retry_deferred_total" in scheduler:
        retry_deferred = _integer(scheduler.get("retry_deferred_total"))
        next_task_retry_at = scheduler.get("next_task_retry_at")
    parsed_retry_at = _datetime(next_task_retry_at)

    return {
        "schema_version": OPENBB_PUBLIC_SCHEMA_VERSION,
        "generated_at_utc": current.isoformat(),
        "read_only": True,
        "production_control_possible": False,
        "health": health,
        "audit_health": _safe_phase(snapshot.get("health")),
        "complete": complete,
        "snapshot_state": snapshot_state,
        "source_updated_at": (
            _datetime(snapshot.get("checked_at")).isoformat()
            if _datetime(snapshot.get("checked_at")) is not None
            else None
        ),
        "source_age_seconds": snapshot_age,
        "process": {
            "supervisor_alive": supervisor_alive,
            "downloader_alive": downloader_alive,
            "phase": phase,
            "wait_reason": wait_reason,
            "wait_until": wait_until.isoformat() if wait_until else None,
            "activity_updated_at": activity_at.isoformat() if activity_at else None,
            "activity_age_seconds": activity_age,
            "scheduler_age_seconds": scheduler_age,
            "phase_age_seconds": phase_age,
            "phase_completed": _integer(downloader_phase.get("endpoints_completed"))
            if phase_current
            else 0,
            "phase_total": _integer(downloader_phase.get("endpoints_total"))
            if phase_current
            else 0,
            "generated_tasks": _integer(downloader_phase.get("generated_tasks"))
            if phase_current
            else 0,
            "auto_start_service": "stockagent-openbb-archive.service",
        },
        "archive": {
            "start_date": "2000-01-01",
            "end_date": archive_end,
            "completion_percent": round(
                _finite(snapshot.get("completion_percent"), 0.0) or 0.0, 6
            ),
            "accepted_tasks": accepted,
            "total_tasks": total,
            "resolved_tasks": _integer(snapshot.get("resolved_tasks")),
            "unresolved_tasks": _integer(snapshot.get("unresolved_tasks")),
            "actionable_unresolved_tasks": _integer(
                snapshot.get("actionable_unresolved_tasks")
            ),
            "retryable_tasks": _integer(snapshot.get("retryable_tasks")),
            "repair_queue_tasks": _integer(snapshot.get("repair_queue_tasks")),
            "retry_deferred_tasks": retry_deferred,
            "next_task_retry_at": (
                parsed_retry_at.isoformat() if parsed_retry_at is not None else None
            ),
            "unavailable_tasks": _integer(snapshot.get("unavailable_tasks")),
            "success_rows": _integer(snapshot.get("success_rows")),
            "endpoint_count": _integer(snapshot.get("endpoint_count")),
            "status_counts": {
                key: _integer(status_counts.get(key))
                for key in (
                    "success",
                    "empty",
                    "pending",
                    "running",
                    "failed",
                    "repair",
                    "unavailable",
                )
            },
        },
        "recent": {
            "accepted_tasks_last_15m": _integer(
                snapshot.get("accepted_tasks_last_15m")
            ),
            "success_rows_last_15m": _integer(snapshot.get("success_rows_last_15m")),
            "tasks_per_minute_last_15m": round(
                _finite(snapshot.get("tasks_per_minute_last_15m"), 0.0) or 0.0,
                6,
            ),
            "minutes_since_last_accepted": _finite(
                snapshot.get("minutes_since_last_accepted")
            ),
        },
        "storage": {
            "free_bytes": disk_free,
            "minimum_free_bytes": min_free,
            "above_safety_floor": disk_free is not None and disk_free >= min_free,
        },
        "l1_compaction": {
            "generated_at_utc": (
                parsed.isoformat()
                if (parsed := _datetime(l1_compaction.get("generated_at_utc")))
                is not None
                else None
            ),
            "source_age_seconds": _age_seconds(
                l1_compaction.get("generated_at_utc"), current
            ),
            "endpoints": _integer(l1_compaction.get("endpoints")),
            "success_files": _integer(l1_compaction.get("success_files")),
            "success_rows": _integer(l1_compaction.get("success_rows")),
            "compacted_files": _integer(l1_compaction.get("compacted_files")),
            "compacted_rows": _integer(l1_compaction.get("compacted_rows")),
            "pending_files": _integer(l1_compaction.get("pending_files")),
            "pending_rows": _integer(l1_compaction.get("pending_rows")),
            "active_segments": _integer(l1_compaction.get("active_segments")),
            "source_bytes": _integer(l1_compaction.get("source_bytes")),
            "output_bytes": _integer(l1_compaction.get("output_bytes")),
            "new_segments": _integer(l1_compaction.get("new_segments")),
            "stale_segments": _integer(l1_compaction.get("stale_segments")),
            "deferred_query_view_count": len(deferred_query_views),
            "deferred_query_views": deferred_query_views,
            "fred_query_published": (
                isinstance(fred_action, str) and
                (fred_action == "rebuilt" or fred_action.startswith("reused_")) and
                "economy.fred_series" not in deferred_query_views
            ),
            'fred_workload': {key: value for key in ('compacted_files', 'success_files', 'pending_files', 'pending_rows')
                              if type(value := fred_status.get(key)) is int and value >= 0},
            'fred_previous_publication': {'at_utc': previous_publication.isoformat() if previous_publication else None,
                                          'files': fred_previous.get('files') if type(fred_previous.get('files')) is int else None},
            "l0_deleted": bool(l1_compaction.get("l0_deleted")),
        },
        "categories": _category_rows(snapshot),
        "providers": _provider_rows(
            snapshot, scheduler if scheduler_current else {}, current
        ),
        "alerts": _public_alerts(snapshot),
    }


_RANGE_DELTAS = {
    "1h": timedelta(hours=1),
    "1d": timedelta(days=1),
    "1w": timedelta(days=7),
    "1mo": timedelta(days=31),
    "1q": timedelta(days=92),
    "1y": timedelta(days=366),
}


def build_openbb_public_history(
    repo_root: Path, range_key: str, *, now: datetime | None = None
) -> dict[str, Any]:
    """Read the compact trend ledger and return a bounded time range."""

    if range_key not in {*_RANGE_DELTAS, "all"}:
        raise ValueError("unsupported OpenBB history range")
    current = (now or datetime.now(UTC)).astimezone(UTC)
    cutoff = current - _RANGE_DELTAS[range_key] if range_key != "all" else None
    state_dir = Path(repo_root) / "data_openBB" / "_state"
    history_path = state_dir / "monitor_dashboard_history.jsonl"
    projected_rows: list[dict[str, Any]] = []
    try:
        cache_key = history_path.resolve()
        with _HISTORY_CACHE_LOCK, history_path.open("rb") as handle:
            stat = os.fstat(handle.fileno())
            cached = _HISTORY_FILE_CACHE.get(cache_key)
            from stockagent.live.dashboard_updates import metadata_signature
            generation = metadata_signature(stat)
            unchanged = cached is not None and (
                cached.device, cached.inode, cached.size, cached.mtime_ns, cached.ctime_ns
            ) == generation
            if not unchanged:
                # A growing same-inode file may ALSO correct older rows. Prove
                # its retained prefix, not merely size/mtime, before tail reuse.
                checksum = hashlib.sha256()
                verified_bytes = 0
                if (cached is not None and cached.offset <= stat.st_size
                        and (cached.device, cached.inode) == generation[:2]):
                    while verified_bytes < cached.offset:
                        chunk = handle.read(min(1024**2, cached.offset - verified_bytes))
                        if not chunk:
                            raise OSError("OpenBB history changed during prefix verification")
                        checksum.update(chunk)
                        verified_bytes += len(chunk)
                    reusable = checksum.hexdigest() == cached.prefix_sha256
                else:
                    reusable = False
                if reusable:
                    pending = _HistoryFileCache(
                        device=stat.st_dev, inode=stat.st_ino, offset=cached.offset,
                        rows=deque(cached.rows, maxlen=MAX_HISTORY_ROWS),
                    )
                else:
                    handle.seek(0)
                    checksum = hashlib.sha256()
                    pending = _HistoryFileCache(device=stat.st_dev, inode=stat.st_ino)
                while handle.tell() < stat.st_size:
                    start = handle.tell()
                    line = handle.readline(min(32_769, stat.st_size - start))
                    oversized = len(line) > 32_768
                    part_digest = checksum.copy()
                    part_digest.update(line)
                    while oversized and line and not line.endswith(b"\n") and handle.tell() < stat.st_size:
                        line = handle.readline(min(32_769, stat.st_size - handle.tell()))
                        part_digest.update(line)
                    if not line.endswith(b"\n"):
                        break  # Partial writes are retried, never acknowledged.
                    checksum = part_digest
                    pending.offset = handle.tell()
                    if oversized or not line.strip():
                        continue
                    try:
                        raw = json.loads(line)
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        continue
                    pending.parsed_rows += 1
                    if isinstance(raw, Mapping):
                        row = project_openbb_history_row(raw)
                        if row:
                            pending.rows.append(row)
                pending.size, pending.mtime_ns, pending.ctime_ns = generation[2:]
                pending.prefix_sha256 = checksum.hexdigest()
                pending.prefix_verified_bytes = verified_bytes
                if generation != metadata_signature(os.fstat(handle.fileno())) or generation != metadata_signature(history_path.stat()):
                    raise OSError("OpenBB history changed before projection commit")
                cached = pending
                _HISTORY_FILE_CACHE[cache_key] = pending
            if generation != metadata_signature(history_path.stat()):
                raise OSError("OpenBB history changed before projection readback")
            projected_rows = list(cached.rows)
    except OSError:
        projected_rows = []
    rows: deque[dict[str, Any]] = deque(maxlen=MAX_HISTORY_ROWS)
    for row in projected_rows:
        checked_at = _datetime(row.get("checked_at"))
        if checked_at is not None and (cutoff is None or checked_at >= cutoff):
            rows.append(row)
    if not rows:
        latest = project_openbb_history_row(
            _read_json_object(state_dir / "monitor_latest.json")
        )
        checked_at = _datetime(latest.get("checked_at"))
        if (
            latest
            and checked_at is not None
            and (cutoff is None or checked_at >= cutoff)
        ):
            rows.append(latest)
    return {
        "schema_version": OPENBB_PUBLIC_SCHEMA_VERSION,
        "generated_at_utc": current.isoformat(),
        "read_only": True,
        "range": range_key,
        "history": list(rows),
    }
