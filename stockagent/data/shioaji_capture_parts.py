"""Shared selection contract for immutable Shioaji capture parts.

The selector lives in the package because both dataset builders and operator
scripts consume it.  ``downloader.shioaji_capture_parts`` remains a compatibility
import for existing scripts.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any, Iterable


_PART_RE = re.compile(
    r"^(?:capture=(?P<capture_id>[A-Za-z0-9_.-]+)-)?"
    r"worker=(?P<worker>\d+)-part=(?P<part>\d+)-(?P<stamp_ns>\d+)\.parquet$"
)
_PART_COUNT_KEYS = {
    "ticks": "tick_parts",
    "book_events": "book_parts",
    "book_1s": "book_1s_parts",
}


class CaptureDayIndex:
    """One streaming digest of immutable part names per kind/hour and worker.

    Each worker numbers parts monotonically within a kind. The per-hour names
    have the same lexical order at publication and selection. The portable
    receipt authenticates selection only, never the contents of a Parquet.
    """

    def __init__(self, trade_date: str) -> None:
        self.trade_date = trade_date
        self._hours: dict[str, dict[str, Any]] = {kind: {} for kind in _PART_COUNT_KEYS}
        self._valid = True

    def add(self, kind: str, day: str, hour: str, name: str) -> None:
        if self.trade_date != day:
            self._valid = False
            return
        hours = self._hours[kind]
        if hour not in hours:
            if not re.fullmatch(r"(?:[01][0-9]|2[0-3])", hour):
                self._valid = False
                return
            seed = f"capture-directory-v1\0{kind}\0{day}\0{hour}\0"
            hours[hour] = (0, hashlib.sha256(seed.encode()), "")
        count, digest, last = hours[hour]
        if name <= last:
            # A noncanonical numbering sequence cannot certify day pruning.
            self._valid = False
            return
        digest.update(name.encode() + b"\0")
        hours[hour] = (count + 1, digest, name)

    def snapshot(self, kind: str) -> dict[str, Any] | None:
        if not self._valid:
            return None
        return {
            hour: {"parts": count, "names_sha256": digest.hexdigest()}
            for hour, (count, digest, _) in sorted(self._hours[kind].items())
        }

    def receipt(self, indexed_parts: int) -> dict[str, Any] | None:
        count = sum(n for hours in self._hours.values() for n, _, _ in hours.values())
        if not self._valid or not count or count != indexed_parts:
            return None
        return {kind: self.snapshot(kind) for kind in _PART_COUNT_KEYS}


def _indexed_workers(
    manifests: list[dict[str, Any]], capture_id: str | None, day: str,
) -> dict[int, CaptureDayIndex]:
    """Only the date-filtered TAIFEX writer can certify this scope.

    Older manifests can legitimately include a cached event on another day.
    Keep their historical cross-date count rule unchanged.
    """
    if not any("capture_day_index_v1" in item for item in manifests):
        return {}
    if (not re.fullmatch(r"[0-9a-f]{32}", capture_id or "")
            or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", day)):
        raise RuntimeError("invalid indexed TAIFEX capture identity")
    indexes = {}
    for item in manifests:
        if "capture_day_index_v1" not in item:
            continue  # A partially indexed group still requires cross-date discovery.
        route = item["capture_day_index_v1"]
        parts = [item.get(key) for key in _PART_COUNT_KEYS.values()]
        indexed = item.get("producer_seal_indexed_parts")
        if (type(item.get("schema_version")) is not int or item["schema_version"] != 3
                or item.get("status") != "complete"
                or item.get("source") != "shioaji_taifex_tick_bidask_v1"
                or item.get("trade_date") != day
                or type(item.get("dropped_events")) is not int or item["dropped_events"] != 0
                or type(item.get("worker_index")) is not int
                or type(indexed) is not int or indexed <= 0
                or not all(type(n) is int and n >= 0 for n in parts)
                or sum(parts) != indexed
                or not isinstance(route, dict) or route.keys() != _PART_COUNT_KEYS.keys()):
            raise RuntimeError("invalid indexed TAIFEX worker manifest")
        for kind, part_key in _PART_COUNT_KEYS.items():
            by_hour = route[kind]
            if (not isinstance(by_hour, dict) or not all(
                    isinstance(hour, str) and re.fullmatch(r"(?:[01][0-9]|2[0-3])", hour)
                    and isinstance(rec, dict) and type(rec.get("parts")) is int and rec["parts"] > 0
                    and isinstance(rec.get("names_sha256"), str)
                    and re.fullmatch(r"[0-9a-f]{64}", rec["names_sha256"])
                    for hour, rec in by_hour.items())
                    or sum(rec["parts"] for rec in by_hour.values()) != item[part_key]):
                raise RuntimeError("invalid indexed TAIFEX hour counts")
        indexes[item["worker_index"]] = CaptureDayIndex(day)
    return indexes


def _select_indexed(
    partition: Path, kind: str, capture_id: str, by_worker: dict[int, dict[str, Any]],
    indexes: dict[int, CaptureDayIndex],
) -> list[Path]:
    # Include unclaimed hours of the selected day to catch unexpected files.
    # Check file types on the directory entries rather than stat each payload.
    if partition.is_symlink() or partition.parent.is_symlink():
        raise RuntimeError("redirected indexed capture partition")
    selected = []
    prefix = f"capture={capture_id}-worker="
    try:
        with os.scandir(partition) as entries:
            hours = []
            for item in entries:
                if not item.name.startswith("hour="):
                    continue
                if not item.is_dir(follow_symlinks=False):
                    raise RuntimeError("invalid indexed capture hour directory")
                hours.append(item.name)
        for folder in sorted(hours):
            hour = folder[5:]
            directory = partition / folder
            names = []
            with os.scandir(directory) as entries:
                for entry in entries:
                    name = entry.name
                    if not name.startswith(prefix) or not name.endswith(".parquet"):
                        continue
                    match = _PART_RE.fullmatch(name)
                    if not match or match.group("capture_id") != capture_id:
                        continue
                    worker = int(match.group("worker"))
                    if worker not in indexes:
                        continue
                    if not entry.is_file(follow_symlinks=False):
                        raise RuntimeError("invalid indexed TAIFEX capture path")
                    names.append((name, worker))
            for name, worker in sorted(names):
                index = indexes[worker]
                index.add(kind, index.trade_date, hour, name)
                selected.append(directory / name)
    except OSError as exc:
        raise RuntimeError("cannot read indexed TAIFEX partition") from exc
    for worker, index in indexes.items():
        expected_names = by_worker[worker]["capture_day_index_v1"][kind]
        if index.snapshot(kind) != expected_names:
            raise RuntimeError(f"worker {worker} {kind} capture name digest mismatch")
    if not selected:
        raise RuntimeError(f"no {kind} parquet files found for selected capture")
    return selected


def read_capture_manifests(
    capture_root: Path,
    trade_date: str,
    *,
    session: str | None = None,
) -> list[dict[str, Any]]:
    manifest_dir = capture_root / "manifests" / f"trade_date={trade_date}"
    if session is not None:
        normalized = str(session).strip().lower()
        if normalized not in {"day", "night"}:
            raise ValueError(f"unsupported TAIFEX capture session: {session!r}")
        session_dir = manifest_dir / f"session={normalized}"
        if session_dir.is_dir():
            manifest_dir = session_dir
        elif normalized == "night":
            return []
    paths = sorted(manifest_dir.glob("worker=*.json"))
    manifests: list[dict[str, Any]] = []
    for path in paths:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise RuntimeError(f"JSON root is not an object: {path}")
        manifests.append(payload)
    return manifests


def read_capture_manifest_groups(
    capture_root: Path, trade_date: str
) -> list[tuple[str | None, list[dict[str, Any]]]]:
    """Read immutable capture groups without mixing distinct capture IDs.

    New TAIFEX captures use session-scoped manifests.  A mirrored top-level day
    manifest remains for older consumers, so it is ignored whenever any
    session-scoped group exists.
    """

    manifest_dir = capture_root / "manifests" / f"trade_date={trade_date}"
    session_groups: list[tuple[str | None, list[dict[str, Any]]]] = []
    for session in ("night", "day"):
        session_dir = manifest_dir / f"session={session}"
        if not session_dir.is_dir():
            continue
        manifests = read_capture_manifests(
            capture_root, trade_date, session=session
        )
        if manifests:
            session_groups.append((session, manifests))
    if session_groups:
        return session_groups
    manifests = read_capture_manifests(capture_root, trade_date)
    return [(None, manifests)] if manifests else []


def shared_capture_id(manifests: Iterable[dict[str, Any]]) -> str | None:
    manifest_list = list(manifests)
    schema_versions = {int(item.get("schema_version", -1)) for item in manifest_list}
    if schema_versions and min(schema_versions) >= 3:
        capture_ids = {str(item.get("capture_id", "")) for item in manifest_list}
        if len(capture_ids) != 1 or "" in capture_ids:
            raise RuntimeError(
                f"worker manifests do not share one capture_id: {sorted(capture_ids)}"
            )
        return next(iter(capture_ids))
    if any(version >= 3 for version in schema_versions):
        raise RuntimeError(
            f"worker manifests mix capture schemas: {sorted(schema_versions)}"
        )
    return None


def _legacy_write_window_ns(manifest: dict[str, Any]) -> tuple[int, int]:
    try:
        started = datetime.fromisoformat(str(manifest["started_at_utc"]))
        finished = datetime.fromisoformat(str(manifest["finished_at_utc"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(
            "legacy capture manifest lacks a valid started/finished interval"
        ) from exc
    if started.tzinfo is None:
        started = started.replace(tzinfo=timezone.utc)
    if finished.tzinfo is None:
        finished = finished.replace(tzinfo=timezone.utc)
    # Schema-2 manifests store whole seconds. The lower bound was rounded down;
    # keep the upper bound exclusive at the following second so the final flush
    # in the recorded finish second is retained.
    return (
        int(started.timestamp() * 1_000_000_000),
        int((finished + timedelta(seconds=1)).timestamp() * 1_000_000_000),
    )


def select_capture_part_paths(
    *,
    capture_root: Path,
    kind: str,
    trade_date: str,
    manifests: Iterable[dict[str, Any]],
    verify_part_counts: bool = True,
) -> list[Path]:
    if kind not in _PART_COUNT_KEYS:
        raise ValueError(f"unsupported capture kind: {kind}")
    manifest_list = list(manifests)
    capture_id = shared_capture_id(manifest_list)
    by_worker = {int(item["worker_index"]): item for item in manifest_list}
    if len(by_worker) != len(manifest_list):
        raise RuntimeError("capture manifests contain duplicate worker indices")
    legacy_windows = (
        {
            worker: _legacy_write_window_ns(manifest)
            for worker, manifest in by_worker.items()
        }
        if capture_id is None
        else {}
    )
    selected: list[Path] = []
    counts = {worker: 0 for worker in by_worker}
    partition = capture_root / kind / f"trade_date={trade_date}"
    capture_has_explicit_trade_date = bool(
        capture_id is not None
        and all(str(item.get("trade_date") or "") == trade_date for item in manifest_list)
    )
    indexes = _indexed_workers(manifest_list, capture_id, trade_date)
    if indexes and len(indexes) == len(by_worker):
        assert capture_id is not None
        return _select_indexed(partition, kind, capture_id, by_worker, indexes)
    if capture_has_explicit_trade_date:
        candidate_paths = sorted(
            (capture_root / kind).glob(
                f"trade_date=*/hour=*/capture={capture_id}-worker=*-part=*.parquet"
            )
        )
    else:
        candidate_paths = sorted(partition.rglob("*.parquet"))
    for path in candidate_paths:
        match = _PART_RE.fullmatch(path.name)
        if match is None:
            continue
        worker = int(match.group("worker"))
        if worker not in by_worker:
            continue
        file_capture_id = match.group("capture_id")
        if capture_id is not None:
            belongs = file_capture_id == capture_id
        else:
            start_ns, end_ns = legacy_windows[worker]
            stamp_ns = int(match.group("stamp_ns"))
            belongs = file_capture_id is None and start_ns <= stamp_ns < end_ns
        if belongs:
            if worker in indexes:
                if (path.parent.parent != partition or path.parent.is_symlink()
                        or path.is_symlink() or not path.is_file()):
                    raise RuntimeError("invalid indexed TAIFEX capture path")
                indexes[worker].add(kind, trade_date, path.parent.name[5:], path.name)
            counts[worker] += 1
            if f"trade_date={trade_date}" in path.parts:
                selected.append(path)
    for worker, index in indexes.items():
        expected_names = by_worker[worker]["capture_day_index_v1"][kind]
        if index.snapshot(kind) != expected_names:
            raise RuntimeError(f"worker {worker} {kind} capture name digest mismatch")
    if verify_part_counts:
        part_key = _PART_COUNT_KEYS[kind]
        for worker, manifest in by_worker.items():
            expected = int(manifest.get(part_key, -1))
            if counts[worker] != expected:
                raise RuntimeError(
                    f"worker {worker} {kind} part count mismatch "
                    f"manifest={expected} actual={counts[worker]}"
                )
    if not selected:
        raise RuntimeError(f"no {kind} parquet files found for selected capture")
    return selected


__all__ = [
    "read_capture_manifest_groups",
    "read_capture_manifests",
    "select_capture_part_paths",
    "shared_capture_id",
]
