#!/usr/bin/env python3
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
from datetime import UTC, date, datetime, timedelta
import fcntl
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import stat
import sys
import tempfile
from pathlib import Path, PurePosixPath
import time
from typing import Any, Mapping

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.data_sync.desync_snapshots import (  # noqa: E402
    SnapshotError,
    atomic_write_json,
    sha256_file,
)
from stockagent.data_sync.archive_schedule import service_increment_root
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data_sync.dataset_migration import _PublicationObjectCapacity
from scripts.bybit_refresh_inputs import materialization_input_signature  # noqa: E402
from stockagent.data_sync.packed_snapshots import (  # noqa: E402
    PackedPublicationBusy,
    _check_packed_read_authority,
    _normalize_included_root_files,
    initialize_packed_layout,
    publish_packed_snapshot,
    resolve_latest_packed,
)

DEFAULT_CATALOG = REPO_ROOT / "configs" / "data_sync" / "packed_datasets.json"
DEFAULT_RETENTION_CONFIG = REPO_ROOT / "configs" / "data_sync" / "packed_retention.json"
SOURCE_LOCK_WAIT_SECONDS = 180.0
CATALOG_PUBLICATION_CONTRACT = "catalog_entry_publication_v1"


def catalog_publication_identity(entry: Mapping[str, Any]) -> str:
    """Bind the exact enrolled scope/rights/gates, not a moving source clock."""
    return hashlib.sha256(json.dumps(
        {"contract": CATALOG_PUBLICATION_CONTRACT, "entry": dict(entry)},
        sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()


class SourceCoordinationLockTimeout(SnapshotError):
    """The bounded wait expired while another source owner held the lock."""


class SourceFreshnessExpired(SnapshotError):
    """A valid source proof reached its retry clock; never admit a stale head."""


def _native_source_lock_entries(entry: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Use the original producers' locks, without changing catalog/source scope.

    Process discovery cannot serialize a collector that starts after discovery.
    The CEX collector and daily materializer already share .download.lock;
    taking that same inode closes this race for both full and tail updates.
    Only known canonical locations participate, never discovered *.lock files.
    """
    source = _source_path(entry).absolute()
    dataset = str(entry.get("dataset", ""))
    locks: list[tuple[str, Path]] = []
    if dataset in {"okx", "bybit", "binance"} and source == REPO_ROOT / ("data_" + dataset):
        # The enrolled Bybit workspace is a whole-root compatibility alias.
        # Bind its canonical target once; redirected grains below that target
        # are still rejected, and no unrelated catalog path is admitted.
        original_root = source.resolve(strict=True)
        grains = ('1m', '15m', 'daily')
        if dataset == 'bybit':
            grains += ('funding', 'perpetual_daily', 'public_features')
        for grain in grains:
            directory = original_root / grain
            if directory.exists():
                if directory.resolve() != directory or not directory.is_dir():
                    raise SnapshotError("canonical CEX writer directory is redirected")
                locks.append((grain + "/.download.lock", original_root))
    if (dataset == "tw-minute-train"
            and source == REPO_ROOT / "data_tw_minute/research_dataset"):
        # The scheduled backfill's runner lock remains the primary owner.
        # Direct builders and repairs also share this root lock; taking both
        # in that order prevents a writer from starting after process discovery.
        locks.append((".download.lock", source))
    if (dataset == "forex-pepperstone"
            and source == REPO_ROOT / "data_peperstone"):
        locks.append((".download.lock", source))
    taifex_root = REPO_ROOT / "data_taifex_public_history"
    if ((dataset == "taifex-public-history" and source == taifex_root)
            or (dataset == "taifex-rule-history" and source == taifex_root / "rules")):
        locks.append((".download.lock", taifex_root))
    research_roots = {
        "tw-public-research-wide-2014": "data_tw_public_research_wide_2014_v1",
        "tw-public-research-all-observed-2014-v3": "data_tw_public_research_all_observed_2014_v3",
        "tw-public-research-finlab-2014-v4": "data_tw_public_research_finlab_2014_v4",
    }
    if (dataset in research_roots
            and source == Path("/srv/stockagent-live") / research_roots[dataset]):
        if dataset == "tw-public-research-finlab-2014-v4":
            from stockagent.data.finlab_acquisition_contract import FINLAB_RESEARCH_STAGE_LOCK
            locks.append((FINLAB_RESEARCH_STAGE_LOCK, source.parent))
        else:
            locks.append((".locks/tw-public-refresh.lock", source.parent))
    return [{**entry, "source": str(root / "source-owner-scope"),
             "source_coordination_lock_scope": "source_parent",
             "source_coordination_lock": relative}
            for relative, root in locks]


@contextmanager
def _publication_source_locks(entry: Mapping[str, Any], *, inherited_fd: int | None = None,
                              wait_seconds: float | None = None):
    """One bounded admission budget; release every source lock before cold recovery."""
    native = _native_source_lock_entries(entry)
    duration = SOURCE_LOCK_WAIT_SECONDS if wait_seconds is None else wait_seconds
    deadline = time.monotonic() + duration
    with ExitStack() as owners:
        primary = owners.enter_context(_source_coordination_lock(
            entry, inherited_fd=inherited_fd, wait_seconds=wait_seconds))
        native_fds = []
        for original_owner in native:
            native_fds.append(owners.enter_context(_source_coordination_lock(
                original_owner, wait_seconds=max(0.0, deadline - time.monotonic()))))
        yield {"primary_fd": primary, "native_lock_fds": tuple(native_fds)}


def _coordinated_native_waiters(entry, blockers, held_lock_fds):
    """Recognize only native collectors waiting behind our original lock.

    This is not a process-name override. Publication must already own every
    native lock. The same canonical collector must still have an open FD for
    one of those exact inodes. Its audited writer body is entirely within
    exclusive_dataset_lock, so it cannot concurrently write this workspace.
    Unknown writers, shell programs and unrelated/custom output locks remain
    blockers. Never use this proof after the publication context exits.
    """
    if not held_lock_fds or not blockers:
        return []
    scripts = {
        "binance": {"download_binance_perp_1m.py", "download_binance_perp_15m.py"},
        "okx": {"download_okx_perp_1m.py", "download_okx_perp_daily.py"},
        "bybit": {"download_bybit_perp_1m.py", "download_bybit_perp_daily.py"},
    }.get(entry["dataset"], set())
    native = _native_source_lock_entries(entry) if scripts else []
    if not native or len(native) != len(held_lock_fds):
        return []
    inodes = set()
    for owner, fd in zip(native, held_lock_fds, strict=True):
        if type(fd) is not int:
            return []
        path = _source_path(owner).parent / owner["source_coordination_lock"]
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(opened, path.lstat()):
            raise SnapshotError("native writer owner changed before source admission")
        inodes.add((opened.st_dev, opened.st_ino))
    waiters = []
    for blocker in blockers:
        if blocker["pattern"] not in scripts:
            continue
        proc = Path("/proc") / str(blocker["pid"])
        try:
            raw = (proc / "cmdline").read_bytes()
            argv = [part.decode("utf-8", errors="strict") for part in raw.split(b"\0") if part]
            if (not argv or shlex.join(argv) != blocker["command"]
                    or re.fullmatch(r"python(?:\d+(?:\.\d+)*)?", Path(argv[0]).name) is None):
                continue
            options = list(argv[1:])
            while options and options[0] in {"-u", "-B", "-s", "-E", "-I"}:
                options.pop(0)
            name = blocker["pattern"]
            if options[:2] == ["-m", "downloader." + name[:-3]]:
                canonical = True
            elif options and not options[0].startswith("-"):
                script = Path(options[0])
                if not script.is_absolute():
                    script = (proc / "cwd").resolve(strict=True) / script
                canonical = script.resolve(strict=True) == REPO_ROOT / "downloader" / name
            else:
                canonical = False
            if not canonical:
                continue
            observed = []
            for fd_path in (proc / "fd").iterdir():
                try:
                    info = fd_path.stat()
                    key = (info.st_dev, info.st_ino)
                    if stat.S_ISREG(info.st_mode) and key in inodes:
                        observed.append({"device": key[0], "inode": key[1]})
                except FileNotFoundError:
                    continue
            if observed and (proc / "cmdline").read_bytes() == raw:
                waiters.append({**blocker, "held_native_lock_inodes": observed,
                                "state": "excluded_by_original_native_writer_lock"})
        except (OSError, UnicodeError):
            continue  # Incomplete process evidence retains the original blocker.
    return waiters


def _expected_bybit_signature(value: object) -> dict[str, object]:
    if (
        not isinstance(value, dict)
        or set(value) != {"files", "metadata_sha256"}
        or type(value.get("files")) is not int
        or value["files"] < 0
        or not isinstance(value.get("metadata_sha256"), str)
        or re.fullmatch(r"[0-9a-f]{64}", value["metadata_sha256"]) is None
    ):
        raise SnapshotError("invalid expected Bybit input signature")
    return dict(value)


def _parse_expected_bybit_signature(text: str) -> dict[str, object]:
    try:
        return _expected_bybit_signature(json.loads(text))
    except (ValueError, SnapshotError) as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


@contextmanager
def _source_coordination_lock(
    entry: Mapping[str, Any],
    *,
    inherited_fd: int | None = None,
    wait_seconds: float | None = None,
):
    """Serialize a catalogued publisher with cooperative source writers.

    The packed publisher's stat/hash/fingerprint checks remain authoritative;
    this lock only closes the scheduled writer's check-then-start race. A
    subprocess may borrow the owner's open file description through pass_fds;
    it must neither unlock nor close that descriptor on context exit.
    """
    configured = entry.get("source_coordination_lock")
    def check_retained_workspace() -> None:
        if entry.get("dataset") in {"cftc-legacy-pre2000", "fred-crypto-macro", "forex-pepperstone", "tw-minute-source-cold",
                                     "taifex-public-history", "taifex-rule-history"}:
            from stockagent.data_sync import workspace_source_handoff
            workspace_source_handoff.guard_path(_source_path(entry))
    check_retained_workspace()
    mode = entry.get("source_coordination_lock_mode", "exclusive")
    if mode not in {"exclusive", "shared_read"}:
        raise SnapshotError("invalid source coordination lock mode")
    if mode == "shared_read" and (entry.get("dataset") != "tw-public"
            or entry.get("completed_forward_key") is not None or not configured):
        raise SnapshotError("shared source read lease is enrolled only for TW public publication")
    operation = fcntl.LOCK_SH if mode == "shared_read" else fcntl.LOCK_EX
    if not configured:
        if inherited_fd is not None:
            raise SnapshotError("inherited source lock requires a catalogued lock")
        yield None
        return
    relative = Path(str(configured))
    if relative.is_absolute() or not relative.parts or any(
        part in {"", ".", ".."} for part in relative.parts
    ):
        raise SnapshotError(f"invalid source coordination lock: {configured!r}")
    scope = entry.get("source_coordination_lock_scope", "repo")
    if scope not in {"repo", "source_parent"}:
        raise SnapshotError(f"invalid source coordination lock scope: {scope!r}")
    lock_root = REPO_ROOT if scope == "repo" else _source_path(entry).resolve().parent
    requested = lock_root.absolute() / relative
    path = requested.resolve()
    if not path.is_relative_to(lock_root.resolve()):
        raise SnapshotError(f"source coordination lock leaves {scope}: {configured!r}")
    if path != requested:
        raise SnapshotError("source coordination lock is redirected")
    existing_forward_owner = entry.get("completed_forward_key") is not None

    def check_existing_owner(descriptor: int | None = None) -> None:
        check_retained_workspace()
        if not existing_forward_owner:
            return
        source = _source_path(entry).absolute()
        requested = source / f"{entry['completed_forward_key']}.lock"
        current = requested.lstat()
        if (source.resolve() != source or path != requested or not stat.S_ISREG(current.st_mode)
                or current.st_nlink != 1 or current.st_uid != os.geteuid()):
            raise SnapshotError("completed-forward publication requires its existing original key owner")
        if descriptor is not None:
            opened = os.fstat(descriptor)
            if (opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino):
                raise SnapshotError("completed-forward key owner changed during publication")

    check_existing_owner()
    if inherited_fd is not None:
        if type(inherited_fd) is not int or inherited_fd < 3:
            raise SnapshotError("inherited source lock fd must be an integer >= 3")
        try:
            held = os.fstat(inherited_fd)
            expected = path.stat()
            if not stat.S_ISREG(held.st_mode) or not stat.S_ISREG(expected.st_mode):
                raise SnapshotError("inherited source lock must be a regular file")
            if (held.st_dev, held.st_ino) != (expected.st_dev, expected.st_ino):
                raise SnapshotError("inherited source lock does not match the catalog lock")
            if mode == "shared_read":
                # Never convert the parent's lock: an EX owner must retain
                # EX, while reasserting EX on a shared lease would exclude
                # model readers (and a failed conversion can lose the lease).
                # Linux fdinfo proves THIS open description owns the flock;
                # another reader of the same inode is not sufficient proof.
                info = Path(f"/proc/self/fdinfo/{inherited_fd}").read_text()
                if not any(line.startswith("lock:") and "FLOCK" in line.split()
                           and {"READ", "WRITE"}.intersection(line.split())
                           for line in info.splitlines()):
                    raise SnapshotError("inherited shared source descriptor has no held flock")
            else:
                # The original exclusive-owner contract remains unchanged.
                fcntl.flock(inherited_fd, operation | fcntl.LOCK_NB)
            current = path.stat()
            if (held.st_dev, held.st_ino) != (current.st_dev, current.st_ino):
                raise SnapshotError("catalog source lock changed while borrowing it")
        except OSError as exc:
            raise SnapshotError(f"cannot borrow source coordination lock: {exc}") from exc
        check_existing_owner(inherited_fd)
        try:
            yield inherited_fd
        finally:
            check_existing_owner(inherited_fd)
        return
    duration = SOURCE_LOCK_WAIT_SECONDS if wait_seconds is None else wait_seconds
    if (
        isinstance(duration, bool)
        or not isinstance(duration, (int, float))
        or not math.isfinite(duration)
        or duration < 0
    ):
        raise SnapshotError("source coordination lock wait must be finite and nonnegative")
    if not existing_forward_owner:
        path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    deadline = started + duration
    flags = os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW
    handle = os.fdopen(os.open(path, flags | (0 if existing_forward_owner else os.O_CREAT), 0o600), "r+b")
    with handle:
        opened = os.fstat(handle.fileno())
        if (not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1
                or opened.st_uid != os.geteuid()):
            raise SnapshotError("source coordination lock must be an owned single-link regular file")
        while True:
            try:
                fcntl.flock(handle, operation | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise SourceCoordinationLockTimeout(
                        f"timed out waiting for source coordination lock: {path}"
                    ) from None
                time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
        check_existing_owner(handle.fileno())
        if not os.path.samestat(opened, path.lstat()):
            raise SnapshotError("source coordination lock inode changed during acquisition")
        print(
            f"source_coordination_lock dataset={entry['dataset']} "
            f"wait_seconds={time.monotonic() - started:.3f}",
            file=sys.stderr,
            flush=True,
        )
        # Close only our descriptor. Explicit LOCK_UN would also release a
        # surviving child's inherited open file description after owner failure.
        try:
            yield handle.fileno()
        finally:
            check_existing_owner(handle.fileno())
            if not os.path.samestat(opened, path.lstat()):
                raise SnapshotError("source coordination lock inode changed during publication")


def _load_catalog(path: Path, include_families: bool = False) -> list[dict[str, Any]]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SnapshotError(f"cannot read data release catalog {path}: {exc}") from exc
    if not isinstance(value, dict) or int(value.get("schema_version", -1)) != 1:
        raise SnapshotError(f"unsupported data release catalog: {path}")
    datasets = value.get("datasets")
    if not isinstance(datasets, list):
        raise SnapshotError("catalog datasets must be a list")
    families = value.get("publication_families", [])
    if not isinstance(families, list):
        raise SnapshotError("catalog publication families must be a list")
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, raw in enumerate([*datasets, *families]):
        if not isinstance(raw, dict):
            raise SnapshotError("catalog dataset entry must be an object")
        dataset = str(raw.get("dataset", ""))
        if not dataset or dataset in seen:
            raise SnapshotError(f"duplicate or empty catalog dataset: {dataset!r}")
        service_increment_root(raw)
        if "loose_threshold_bytes" in raw:
            _loose_threshold_bytes(raw)
        if "pack_layout" in raw or "pack_target_bytes" in raw:
            from stockagent.data_sync.packed_snapshots import (
                MAX_SOURCE_PACK_TARGET_BYTES, PATH_HASH_PACK_LAYOUT, SOURCE_PACK_LAYOUTS,
            )
            layout = raw.get("pack_layout")
            if not isinstance(layout, str) or layout not in {PATH_HASH_PACK_LAYOUT, *SOURCE_PACK_LAYOUTS}:
                raise SnapshotError("catalog pack layout must be explicitly recognized")
            target = raw.get("pack_target_bytes")
            if "pack_target_bytes" in raw and (layout not in SOURCE_PACK_LAYOUTS or type(target) is not int
                                               or not 0 <= target <= MAX_SOURCE_PACK_TARGET_BYTES):
                raise SnapshotError("catalog source pack target is invalid")
        if "large_file_layout" in raw and (not isinstance(raw["large_file_layout"], str)
                or raw["large_file_layout"] not in {"chunked-v1", "whole-file-v1"}):
            raise SnapshotError("catalog new large-file layout must be explicitly recognized")
        if "file_chunk_bytes" in raw:
            from stockagent.data_sync.packed_snapshots import MAX_FILE_CHUNK_BYTES
            count = raw["file_chunk_bytes"]
            if (type(count) is not int or not 1 <= count <= MAX_FILE_CHUNK_BYTES
                    or raw.get("reader_contract") not in {"packed-v2-chunks", "packed-v3-content-alias"}):
                raise SnapshotError("chunk publication requires bounded bytes and explicit packed-v2-chunks or packed-v3-content-alias readers")
        if "closed_source_contract" in raw:
            from stockagent.data_sync.closed_source import validate_catalog
            validate_catalog(raw)
        if 'retained_source_contract' in raw:
            from stockagent.data_sync.retained_source import validate_catalog
            validate_catalog(raw)
        is_family = index >= len(datasets)
        if is_family != ("publication_family" in raw):
            raise SnapshotError("catalog publication families must be separate from concrete source datasets")
        if is_family:
            from stockagent.data_sync.completed_forward_publication import validate_template
            validate_template(raw)
        elif "completed_forward_key" in raw:
            raise SnapshotError("completed-forward keys must be explicit CLI selections")
        if "included_root_files" in raw:
            if not isinstance(raw["included_root_files"], list):
                raise SnapshotError("catalog included root files must be an explicit list")
            _normalize_included_root_files(raw["included_root_files"])
            if raw.get("excluded_subtrees"):
                raise SnapshotError("catalog root files cannot be combined with subtree omissions")
        seen.add(dataset)
        if not is_family or include_families:
            result.append(raw)
    return result


def _loose_threshold_bytes(entry: Mapping[str, Any]) -> int:
    if "loose_threshold_bytes" not in entry:
        return int(entry["loose_threshold_mib"]) * 1024 * 1024
    value = entry["loose_threshold_bytes"]
    if "loose_threshold_mib" in entry or type(value) is not int or not 0 < value < 2**63:
        raise SnapshotError("catalog loose threshold requires one explicit positive integer byte count")
    return value


def _running_commands() -> list[tuple[int, str]]:
    commands: list[tuple[int, str]] = []
    own_pid = os.getpid()
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            pid = int(path.parent.name)
            if pid == own_pid:
                continue
            command = shlex.join([value.decode("utf-8", errors="replace")
                                  for value in path.read_bytes().split(b"\0") if value])
        except (OSError, ValueError):
            continue
        if command:
            commands.append((pid, command))
    return commands


def _blockers(entry: Mapping[str, Any], commands: list[tuple[int, str]]) -> list[dict[str, Any]]:
    patterns = [str(item) for item in entry.get("active_process_substrings", [])]
    def matches(command: str, pattern: str) -> bool:
        # A waiting shell wrapper may mention an already-finished downloader
        # inside its -c program. Match actual script argv, not quoted programs.
        if pattern.endswith(".py") and "/" not in pattern:
            try:
                argv = shlex.split(command)
                return any(Path(arg).name == pattern and not any(c.isspace() for c in arg)
                           for arg in argv) or any(
                    arg == '-m' and i + 1 < len(argv)
                    and argv[i + 1].rsplit('.', 1)[-1] == pattern[:-3]
                    for i, arg in enumerate(argv))
            except ValueError:
                return pattern in command  # malformed evidence fails closed
        return pattern in command
    return [
        {"pid": pid, "pattern": pattern, "command": command}
        for pid, command in commands
        for pattern in patterns
        if matches(command, pattern)
    ]


def _source_path(entry: Mapping[str, Any]) -> Path:
    source = Path(str(entry["source"]))
    return source if source.is_absolute() else REPO_ROOT / source


def _source_freshness(entry: Mapping[str, Any]) -> dict[str, Any] | None:
    config = entry.get("freshness")
    if config is None:
        return None
    if not isinstance(config, Mapping):
        raise SnapshotError(f"dataset {entry['dataset']} freshness must be an object")
    relative = PurePosixPath(str(config.get("receipt", "")))
    if relative.is_absolute() or not relative.parts or any(
        part in {"", ".", ".."} for part in relative.parts
    ):
        raise SnapshotError(f"invalid freshness receipt path: {relative}")
    receipt_path = _source_path(entry).joinpath(*relative.parts)
    try:
        payload = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SnapshotError(
            f"cannot read freshness receipt {receipt_path}: {exc}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise SnapshotError(f"freshness receipt must be an object: {receipt_path}")
    field = str(config.get("field", ""))
    value = str(payload.get(field, ""))
    if config.get("format") != "iso-date":
        raise SnapshotError(f"unsupported freshness format for {entry['dataset']}")
    try:
        date.fromisoformat(value)
    except ValueError as exc:
        raise SnapshotError(
            f"freshness field {field} is not an ISO date: {value!r}"
        ) from exc
    required = config.get("required_values", {})
    if not isinstance(required, Mapping):
        raise SnapshotError("freshness required_values must be an object")
    mismatches = {
        str(key): {"expected": expected, "actual": payload.get(key)}
        for key, expected in required.items()
        if payload.get(key) != expected
    }
    if mismatches:
        raise SnapshotError(
            f"freshness receipt completion gate failed: {mismatches}"
        )
    if "max_receipt_age_hours" in config:
        try:
            max_hours = float(config["max_receipt_age_hours"])
            checked = datetime.fromisoformat(str(payload[config["timestamp_field"]]).replace("Z", "+00:00"))
        except (KeyError, TypeError, ValueError) as exc:
            raise SnapshotError("freshness receipt timestamp is missing or invalid") from exc
        if (not 0 < max_hours <= 8760 or checked.tzinfo is None
                or not timedelta(0) <= datetime.now(UTC) - checked.astimezone(UTC) <= timedelta(hours=max_hours)):
            raise SnapshotError("freshness receipt is outside its configured age window")
    if entry["dataset"] == "tw-public-research-finlab-2014-v4":
        from scripts.finlab_release_gate import CONTRACT as FINLAB_GATE_CONTRACT
        try:
            valid_until = datetime.fromisoformat(str(payload["catalog_valid_until_utc"]).replace("Z", "+00:00"))
        except (KeyError, TypeError, ValueError) as exc:
            raise SnapshotError("FinLab release lacks its canonical source-expiry proof") from exc
        if payload.get("catalog_scope_contract") != FINLAB_GATE_CONTRACT or valid_until.tzinfo is None:
            raise SnapshotError("FinLab general-history release proof has expired or changed scope")
        if datetime.now(UTC) >= valid_until.astimezone(UTC):
            raise SourceFreshnessExpired("FinLab general-history release proof has expired or changed scope")
    return {
        "field": field,
        "format": "iso-date",
        "receipt": relative.as_posix(),
        "receipt_sha256": sha256_file(receipt_path),
        "value": value,
    }


def _latest_cold_freshness(
    sync_root: Path | None, dataset: str
) -> dict[str, Any] | None:
    if sync_root is None:
        return None
    try:
        # Freshness non-regression is metadata-backed even while an object's
        # payload is missing. Missing bytes cannot erase a newer date gate.
        resolved = resolve_latest_packed(sync_root, dataset, require_objects=False)
    except SnapshotError:
        return None
    metadata = resolved.manifest.get("metadata", {})
    value = metadata.get("freshness_value") if isinstance(metadata, Mapping) else None
    if not value:
        return None
    return {
        "snapshot_id": resolved.manifest["snapshot_id"],
        "field": metadata.get("freshness_field"),
        "format": metadata.get("freshness_format"),
        "value": str(value),
    }


def _status(
    entry: Mapping[str, Any],
    commands: list[tuple[int, str]],
    *,
    sync_root: Path | None = None,
    held_native_lock_fds: tuple[int, ...] = (),
    closed_storage: dict | None = None,
) -> dict[str, Any]:
    source = _source_path(entry)
    blockers = _blockers(entry, commands)
    waiters = _coordinated_native_waiters(entry, blockers, held_native_lock_fds)
    admitted = {(row["pid"], row["pattern"]) for row in waiters}
    blockers = [row for row in blockers if (row["pid"], row["pattern"]) not in admitted]
    freshness_error: str | None = None
    freshness_retryable = False
    try:
        source_freshness = _source_freshness(entry)
    except SnapshotError as exc:
        source_freshness = None
        freshness_error = str(exc)
        freshness_retryable = isinstance(exc, SourceFreshnessExpired)
    cold_freshness = _latest_cold_freshness(
        sync_root, str(entry["dataset"])
    )
    non_regression = (
        source_freshness is None
        or cold_freshness is None
        or str(source_freshness["value"]) >= str(cold_freshness["value"])
    )
    selection_error = None
    selected = entry.get("included_root_files")
    requires_key = "publication_family" in entry and "completed_forward_key" not in entry
    closed_error = None
    if ("closed_source_contract" in entry and closed_storage is None
            and ((source / "state/closed-source.json").exists()
                 or (source / "state/closed-source.json").is_symlink())):
        try:
            from stockagent.data_sync.closed_source import (
                configured_cache_root, resolve_closed_source, validate_catalog,
            )
            validate_catalog(entry)
            if sync_root is None:
                raise SnapshotError("closed source status requires its cold authority")
            cache = configured_cache_root(sync_root, DEFAULT_RETENTION_CONFIG, repo_root=REPO_ROOT)
            closed_storage = resolve_closed_source(source, sync_root, cache, hash_files=False)[1]
        except (OSError, ValueError, SnapshotError) as error:
            closed_error = str(error)
    names = None
    if "included_root_files" in entry:
        try:
            names = _normalize_included_root_files(selected)
            if names is None or entry.get("excluded_subtrees"):
                raise SnapshotError("invalid catalog root file selection")
            for name in names:
                if not stat.S_ISREG((source / name).lstat().st_mode):
                    raise SnapshotError(f"catalog root file is not regular: {name}")
        except (OSError, SnapshotError) as error:
            selection_error = str(error)
    return {
        "dataset": entry["dataset"],
        "role": entry["role"],
        "source": str(source),
        "source_exists": source.exists(),
        "source_resolved": str(source.resolve()) if source.exists() else None,
        "publish": bool(entry["publish"]),
        "publish_ready": bool(entry["publish"])
        and not requires_key
        and source.is_dir()
        and not blockers
        and freshness_error is None
        and selection_error is None
        and closed_error is None
        and non_regression,
        "active_blockers": blockers,
        **({"coordinated_writer_waiters": waiters} if waiters else {}),
        "source_freshness": source_freshness,
        "latest_cold_freshness": cold_freshness,
        "freshness_non_regression": non_regression,
        "freshness_error": freshness_error,
        **({"freshness_retryable": True} if freshness_retryable else {}),
        "note": entry["note"],
        **({"source_storage": closed_storage} if closed_storage is not None else {}),
        **({"closed_source_error": closed_error} if closed_error is not None else {}),
        **({"publication_family": entry["publication_family"],
            "requires_explicit_completed_forward_key": requires_key}
           if "publication_family" in entry else {}),
        **({"source_selection": {"scope": "explicit_root_files_only", "files": list(names or ())},
            "selection_error": selection_error} if "included_root_files" in entry else {}),
    }


def _public_cex_source(entry: Mapping[str, Any], sync_root: Path) -> Path | None:
    """Select only the enrolled public exchange roots on the original authority."""
    if sync_root != Path('/srv/stockagent-packed') or entry['dataset'] not in {'binance', 'bybit'} or 'source' not in entry:
        return None
    from stockagent.data_sync.workspace_source_handoff import public_cex_publication_source

    return public_cex_publication_source(_source_path(entry).absolute(), entry['dataset'])


def _freeze_cex_controls(source: Path, scratch: Path, deadline: float) -> dict[str, Path]:
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from stockagent.data_sync.partitioned_publication_heads import CEX_PUBLIC_DIRECTORIES, cex_control

    captures: dict[str, Path] = {}
    remaining = 256 * 1024**2
    for scope in CEX_PUBLIC_DIRECTORIES:
        directory = source / scope
        if not os.path.lexists(directory):
            continue
        if directory.resolve(strict=True) != directory or not directory.is_dir():
            raise SnapshotError(f'CEX source controls directory is redirected: {scope}')
        names = {entry.name for entry in directory.iterdir()}
        for name in sorted(names):
            logical = f'{scope}/{name}'
            if not cex_control(logical, legacy=name.endswith('.parquet') and name + '.source.json' not in names):
                continue
            if time.monotonic() >= deadline or remaining <= 0:
                raise SourceCoordinationLockTimeout('CEX control capture reached its short source lease or byte budget')
            raw = read_stable_bytes(directory / name, maximum=min(remaining, 64 * 1024**2))
            target = scratch / logical
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(raw)
            captures[logical] = target
            remaining -= len(raw)
    return captures


def _minute_publication_budget(entry, sync_root):
    """Check an enrolled local minute writer before walking its entire history."""
    source = {'tw-minute-source-cold': 'shioaji_1m', 'tw-minute-train': 'research_dataset'}.get(entry['dataset'])
    if (not source or sync_root != Path('/srv/stockagent-packed')
            or _source_path(entry) != REPO_ROOT / 'data_tw_minute' / source):
        return False
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.dataset_migration import _source_cold_minimum
    _check_d_primary_mount(sync_root)
    reserve = _source_cold_minimum(sync_root)
    free = shutil.disk_usage(sync_root).free
    if free <= reserve:
        raise _PublicationObjectCapacity(0, free, reserve)
    return True


def _publish_entry(
    entry: Mapping[str, Any], args: argparse.Namespace, sync_root: Path
) -> tuple[dict[str, Any], Any | None]:
    if "publication_family" in entry and "completed_forward_key" not in entry:
        return _status(entry, _running_commands(), sync_root=sync_root), None
    if entry.get("publish") is False:
        # A disabled source is not a writer transaction. Do not wait for its
        # lock, or let an unrelated busy provider delay the all-ready batch.
        return _status(entry, _running_commands(), sync_root=sync_root), None
    minute_writer = _minute_publication_budget(entry, sync_root)
    inherited = getattr(args, 'source_lock_fd', None)
    handoff = getattr(args, 'handoff_source_lock', False)
    cex_source = _public_cex_source(entry, sync_root) if inherited is None or handoff else None
    if handoff and (cex_source is None or entry['dataset'] != 'bybit' or inherited is None):
        raise SnapshotError('source lock handoff requires the enrolled Bybit publisher')
    expected_inputs = getattr(args, "expected_bybit_input_signature", None)
    source_guard = None
    if expected_inputs is not None:
        expected_inputs = _expected_bybit_signature(expected_inputs)
        if entry["dataset"] != "bybit" or (inherited is None and cex_source is None):
            raise SnapshotError("expected Bybit inputs require Bybit publication under an inherited lock")
        if _source_path(entry).resolve() != (REPO_ROOT / "data_bybit").resolve():
            raise SnapshotError("Bybit input proof does not match the catalog source")

        def verify_bybit_inputs() -> None:
            try:
                current = materialization_input_signature(REPO_ROOT)
            except (OSError, RuntimeError) as exc:
                raise SnapshotError(f"cannot verify Bybit build inputs: {exc}") from exc
            if current != expected_inputs:
                raise SnapshotError("Bybit materialization inputs changed before publication commit")
        if cex_source is None:
            source_guard = verify_bybit_inputs

    expected_previous = getattr(args, 'expected_previous_manifest_sha256', None)
    if expected_previous is not None:
        if not isinstance(expected_previous, str) or re.fullmatch('[0-9a-f]{64}', expected_previous) is None:
            raise SnapshotError('expected previous manifest must be a lowercase SHA-256')
        prior_guard = source_guard
        def source_guard() -> None:
            if prior_guard is not None:
                prior_guard()
            current = resolve_latest_packed(sync_root, str(entry['dataset']), require_objects=False)
            if current.manifest_sha256 != expected_previous:
                raise SnapshotError('expected previous manifest changed before publication commit')

    # Acquire before the final process/receipt check. A writer that starts
    # between an earlier status call and publication must not escape the gate.
    with ExitStack() as transaction:
        source_locks = transaction.enter_context(ExitStack())
        source_owners = source_locks.enter_context(_publication_source_locks(
            entry, inherited_fd=inherited,
            **({"wait_seconds": 0} if handoff or getattr(args, "all_ready", False) else {}),
        ))
        source_admitted_at = time.monotonic()
        closed = None
        if "closed_source_contract" in entry:
            from stockagent.data_sync.closed_source import (
                configured_cache_root, require_unbound_originals, resolve_closed_source, validate_catalog,
            )
            validate_catalog(entry)
            cache = configured_cache_root(sync_root, args.retention_config, repo_root=REPO_ROOT)
            closed = resolve_closed_source(_source_path(entry), sync_root, cache)
            if closed is None:
                require_unbound_originals(_source_path(entry))
        # A standalone producer may let this canonical publisher acquire the
        # original owner instead of passing an inherited descriptor. Deferred
        # notification still requires both a real held source lock and the
        # caller's unique commit receipt; it never makes an unlocked source
        # publishable or turns queued scans into delivery acceptance.
        if (getattr(args, "defer_scan", False) and getattr(args, "dataset", None)
                and source_owners["primary_fd"] is None
                and not source_owners["native_lock_fds"]):
            raise SnapshotError("single deferred publication requires a held catalog/native source lock")
        status = _status(entry, _running_commands(), sync_root=sync_root,
                         held_native_lock_fds=source_owners["native_lock_fds"],
                         closed_storage=closed[1] if closed is not None else None)
        if not status["publish_ready"]:
            return status, None
        if closed is not None:
            # C may retain only service views. Publishing this partial tree as
            # another complete source release would silently discard the raw.
            status["fixed_closed_release_reused"] = True
            return status, closed[0]
        cex_controls = None
        if cex_source is not None:
            # Native writers may immediately start their next fetch after
            # these bounded controls are copied. The packer's immutable
            # generation/member verification supplies the longer read fence.
            if expected_inputs is not None:
                verify_bybit_inputs()
            scratch = Path(transaction.enter_context(tempfile.TemporaryDirectory(
                prefix=f'stockagent-{entry["dataset"]}-controls-', dir='/dev/shm')))
            cex_controls = _freeze_cex_controls(cex_source, scratch, source_admitted_at + 20)
            if expected_inputs is not None:
                verify_bybit_inputs()
            source_locks.close()
            if handoff:
                # The caller closes its copy before waiting. Closing our copy
                # releases the original OFD at the end of source preparation.
                os.close(inherited)
            status['source_capture'] = {'controls': len(cex_controls),
                'seconds': round(time.monotonic() - source_admitted_at, 3),
                'contract': 'public_cex_immutable_working_head_v1'}
            if getattr(args, 'publication_progress', None) is not None:
                args.publication_progress({'stage': 'released_cex_source_locks', 'acceptance': False,
                                           **status['source_capture']})
        from stockagent.data_sync.parquet_publication import ParquetPublicationSnapshot
        parquet_proof = ParquetPublicationSnapshot(_source_path(entry),
            dataset=entry["dataset"],
            excluded=entry.get("excluded_subtrees", ()),
            included_root_files=entry.get("included_root_files"))
        forward_proof = None
        forward_pin = None
        validation = None
        validation_guard = None
        freshness_guard = None
        if status["source_freshness"] is not None:
            def freshness_guard():
                if _source_freshness(entry) != status["source_freshness"]:
                    raise SnapshotError("source freshness receipt changed before publication commit")
        if entry.get('validation_gate'):
            from scripts.validate_training_sources import validate_catalog_source, verify_unchanged
            validation = validate_catalog_source(entry, repo_root=REPO_ROOT)
            validation_guard = lambda: verify_unchanged(entry, validation, repo_root=REPO_ROOT)
        if "completed_forward_key" in entry:
            from stockagent.data_sync.completed_forward_publication import (
                fixed_pin_path, reuse_fixed_pin, validate_source,
            )
            forward_proof = validate_source(entry, _source_path(entry))
            forward_pin = fixed_pin_path(entry, sync_root=sync_root,
                retention_config=args.retention_config, repo_root=REPO_ROOT)
            existing = reuse_fixed_pin(sync_root, forward_pin, entry, forward_proof)
            if existing is not None:
                if validation_guard is not None:
                    validation_guard()
                if freshness_guard is not None:
                    freshness_guard()
                status["fixed_pin"] = {"path": str(forward_pin), "reused": True,
                                       "snapshot_id": existing.manifest["snapshot_id"]}
                return status, existing
        previous_guard = source_guard
        if validation_guard is not None or forward_proof is not None or freshness_guard is not None or parquet_proof.applicable:
            def source_guard():
                if previous_guard is not None:
                    previous_guard()
                parquet_proof.guard()
                if validation_guard is not None:
                    validation_guard()
                if freshness_guard is not None:
                    freshness_guard()
                if forward_proof is not None:
                    forward_proof.guard()
        version_options = _version_options(entry, args)
        write_admission = getattr(args, 'migration_write_admission', None)
        stage_admission = getattr(args, 'migration_stage_admission', None)
        stage_budget = getattr(args, 'migration_pack_budget', None)
        sealed_hints = getattr(args, 'sealed_pack_hints', None)
        if cex_controls is not None and write_admission is None:
            from stockagent.data_sync.dataset_migration import (
                _catalog_staging_turn, _publication_write_admission, _source_workspace_pack_budget,
            )
            from stockagent.data_sync.packing_checkpoint import SealedPackHints
            from stockagent.data_sync.workspace_volume import path as workspace_path

            def write_admission(size):
                return _publication_write_admission(size, progress=getattr(args, 'publication_progress', None))

            def stage_admission(directory, size):
                return _catalog_staging_turn(directory, size, wait_seconds=180, stopped=lambda: False,
                                             progress=getattr(args, 'publication_progress', None))

            stage_budget = _source_workspace_pack_budget
            sealed_hints = SealedPackHints(workspace_path('migration') / 'public-cex-pack-checkpoints' / entry['dataset'],
                                           sync_root, cex_source, entry['dataset'])
        if (sync_root == Path('/srv/stockagent-packed') and
                (write_admission is not None or
                 (entry['dataset'] == 'tw-public-research-finlab-2014-v4' and version_options.get('file_chunk_bytes')))):
            # Use the bounded native SHA reader for all admitted D migration
            # writers. A legacy loose blob can otherwise stall the whole
            # catalog owner in an uninterruptible DrvFs payload read.
            version_options.update(d_primary_native_chunk_reuse=True,
                                   d_primary_native_chunk_reuse_pipeline=True)
        scheduled_sources = {
            'tw-public': Path('/srv/stockagent-live/data_tw_public'),
            'training-dataset-recipes': REPO_ROOT/'artifacts/operations/training_dataset_recipes',
        }
        if (write_admission is None and sync_root == Path('/srv/stockagent-packed')
                and (minute_writer or scheduled_sources.get(entry['dataset']) == _source_path(entry))):
            # The scheduled publisher and the E-first installer share one D
            # drive. Hold the physical writer only for each exact encoded
            # object. This also supplies the verified mounted-copy fallback
            # with its real reservation if Windows fails before any input.
            from stockagent.data_sync.dataset_migration import _publication_write_admission

            def write_admission(size):
                return _publication_write_admission(size, progress=getattr(args, 'publication_progress', None),
                                                    wait_seconds=60, capacity_wait_seconds=30)
        resolved = publish_packed_snapshot(
            sync_root,
            str(entry["dataset"]),
            _source_path(entry),
            node_id=args.node_id,
            loose_file_threshold_bytes=_loose_threshold_bytes(entry),
            pack_buckets=int(entry["pack_buckets"]),
            pack_layout=entry.get("pack_layout"),
            prefer_source_packs=True,
            pack_target_bytes=entry.get("pack_target_bytes"),
            large_file_layout=entry.get("large_file_layout"),
            **({'require_previous_files_present': True}
               if getattr(args, 'require_previous_files_present', False) else {}),
            **({'merge_previous_missing_files': True}
               if getattr(args, 'merge_previous_missing_files', False) else {}),
            **({'expected_incremental_base': args.expected_incremental_base}
               if getattr(args, 'expected_incremental_base', None) is not None else {}),
            **version_options,
            **({'public_cex_observation': True, 'file_overrides': cex_controls}
               if cex_controls is not None else {}),
            **({'write_admission': write_admission, 'staging_admission': stage_admission,
                'staging_pack_budget': stage_budget} if write_admission is not None else {}),
            **({'local_census_turn': args.local_census_turn}
               if cex_controls is not None and getattr(args, 'local_census_turn', None) is not None else {}),
            **({'journal_preparation': args.journal_preparation}
               if cex_controls is None and getattr(args, 'journal_preparation', None) is not None else {}),
            **({'volatile_migration_metadata': True}
               if cex_controls is not None or getattr(args, 'volatile_migration_metadata', False) else {}),
            excluded_subtrees=[
                str(value) for value in entry.get("excluded_subtrees", [])
            ],
            **({"included_root_files": entry["included_root_files"]}
               if "included_root_files" in entry else {}),
            metadata={
                "role": str(entry["role"]),
                "catalog_schema": "1",
                "catalog_publication_contract": CATALOG_PUBLICATION_CONTRACT,
                "catalog_entry_sha256": catalog_publication_identity(entry),
                **parquet_proof.metadata,
                **(forward_proof.metadata if forward_proof is not None else {}),
                **({'source_validation_contract': str(validation['contract']),
                    'source_validation_identity': str(validation['identity']),
                    'source_validation_status': str(validation['result']['status']),
                    'source_validation_last_date': str(validation['result'].get('end_date',
                                                        validation['result'].get('last_date', ''))),
                    'all_source_coverage_complete_claim': str(validation['result'].get('coverage_complete', False)).lower()}
                   if validation is not None else {}),
                **({
                    "bybit_materialization_input_files": str(expected_inputs["files"]),
                    "bybit_materialization_input_metadata_sha256": str(expected_inputs["metadata_sha256"]),
                } if expected_inputs is not None else {}),
                **(
                    {
                        "freshness_field": str(status["source_freshness"]["field"]),
                        "freshness_format": str(status["source_freshness"]["format"]),
                        "freshness_receipt": str(status["source_freshness"]["receipt"]),
                        "freshness_receipt_sha256": str(
                            status["source_freshness"]["receipt_sha256"]
                        ),
                        "freshness_value": str(status["source_freshness"]["value"]),
                    }
                    if status["source_freshness"] is not None
                    else {}
                ),
            },
            repo_root=REPO_ROOT,
            **({"progress": args.publication_progress}
               if getattr(args, "publication_progress", None) is not None else {}),
            **({"sealed_pack_hints": sealed_hints} if sealed_hints is not None else {}),
            **({"source_guard": source_guard} if source_guard is not None else {}),
            **({"defer_scan": True} if getattr(args, "defer_scan", False) else {}),
            **({"publication_lock_nonblocking": True}
               if getattr(args, "publication_lock_nonblocking", False) else {}),
            **({"batch_directory_fsync": True}
               if getattr(args, "batch_directory_fsync", False) else {}),
            **({"recover_missing_base_objects": True} if args.recover_missing_base_objects else {}),
        )
        if forward_proof is not None:
            from stockagent.data_sync.completed_forward_publication import protect_fixed_pin
            protect_fixed_pin(sync_root, forward_pin, entry, forward_proof, resolved)
            status["fixed_pin"] = {"path": str(forward_pin), "reused": False,
                                   "snapshot_id": resolved.manifest["snapshot_id"]}
        return status, resolved


def _version_options(entry: Mapping[str, Any], args: argparse.Namespace) -> dict[str, int]:
    from stockagent.data_sync.dataset_version_layout import publication_version_options
    return publication_version_options(REPO_ROOT, entry,
        reader_contract=getattr(args, "reader_contract", None))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Publish catalogued canonical datasets through the packed Syncthing "
            "release layer. Downloader work shards are never selected implicitly."
        )
    )
    parser.add_argument("command", choices=("status", "publish", "layout", "migrate"))
    parser.add_argument("dataset", nargs="?")
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    parser.add_argument("--sync-root", type=Path)
    parser.add_argument("--node-id")
    parser.add_argument(
        "--reader-contract", choices=("packed-v1", "packed-v2-chunks", "packed-v3-content-alias"), default="packed-v1",
        help="Explicit source-format rollout assertion. V2 shares unchanged large-file chunks; upgrade consumers first.",
    )
    parser.add_argument("--layout-output", type=Path,
                        help="Write the read-only all-data-root layout inventory (layout command only).")
    parser.add_argument("--completed-forward-key", help="Explicit full v3 CPU forward key; never select the whole cache.")
    parser.add_argument("--retention-config", type=Path, default=DEFAULT_RETENTION_CONFIG,
                        help="Existing retention owner configuration for a completed-forward fixed pin.")
    parser.add_argument(
        "--defer-scan", action="store_true",
        help="Durably queue scans; requires a held catalog/native source lock and unique single-source receipt, or an all-ready batch progress receipt. The existing drain owns synchronization.",
    )
    parser.add_argument(
        "--source-lock-fd", type=int,
        help="Borrow a catalog-matched source lock descriptor for one dataset publication.",
    )
    parser.add_argument('--handoff-source-lock', action='store_true',
                        help='Close the transferred Bybit descriptor after freezing its source controls')
    parser.add_argument(
        "--expected-bybit-input-signature", type=_parse_expected_bybit_signature,
        help="Bind Bybit publication to the refresh input metadata proof (JSON).",
    )
    parser.add_argument(
        "--expected-previous-manifest-sha256",
        help="Require a fixed current dataset manifest under the canonical publication lock.",
    )
    parser.add_argument(
        "--result-receipt", type=Path,
        help="Atomically write the successful single-dataset result to a new local path.",
    )
    parser.add_argument(
        "--batch-progress-receipt", type=Path,
        help="New local all-ready progress path, atomically checkpointed before and after every source. Not peer convergence or migration acceptance.",
    )
    parser.add_argument(
        "--after-dataset",
        help="Resume catalog-ordered all-ready attempts after this explicitly inspected dataset; requires a new batch progress receipt. Does not accept prior sources.",
    )
    parser.add_argument("--recover-missing-base-objects", action="store_true",
        help="Explicit repair: retain damaged history; repack current source members into verified objects before updating the head.")
    parser.add_argument(
        "--all-ready",
        action="store_true",
        help="Publish every catalog entry that is present, publishable and inactive.",
    )
    parser.add_argument("--source-roots-only", action="store_true",
                        help="Scope --all-ready to registered data_* roots; excludes artifact caches and grants no publication rights.")
    parser.add_argument("--migration-state", type=Path,
                        help="Durable operation directory for migrate; source gates and publication rights remain in force.")
    parser.add_argument("--watch", action="store_true", help="migrate: retry deferred sources through this one operation owner.")
    parser.add_argument("--retry-seconds", type=int, default=60)
    parser.add_argument("--maximum-passes", type=int, default=1)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "migrate":
            from stockagent.data_sync.dataset_migration import migrate_catalog
            if (args.dataset or args.all_ready or args.source_roots_only or args.sync_root is None
                    or args.migration_state is None or args.completed_forward_key
                    or args.source_lock_fd is not None or args.after_dataset
                    or args.result_receipt or args.batch_progress_receipt or args.layout_output
                    or args.expected_previous_manifest_sha256 is not None):
                raise SnapshotError("migrate requires --sync-root and --migration-state, without publication selections")
            result = migrate_catalog(REPO_ROOT, args, _load_catalog(args.catalog.resolve()))
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["state"] == "verified" else 75
        if args.migration_state is not None or args.watch:
            raise SnapshotError("--migration-state and --watch require migrate")
        if args.source_roots_only and (args.command != "publish" or not args.all_ready or args.dataset):
            raise SnapshotError("--source-roots-only requires publish --all-ready without an explicit dataset")
        if args.expected_previous_manifest_sha256 is not None and (
                args.command != 'publish' or not args.dataset or args.all_ready
                or re.fullmatch('[0-9a-f]{64}', args.expected_previous_manifest_sha256) is None):
            raise SnapshotError('expected previous manifest requires one dataset and a lowercase SHA-256')
        if args.completed_forward_key is not None:
            from stockagent.data_sync.completed_forward_publication import validate_key
            validate_key(args.completed_forward_key)
            if not args.dataset or args.all_ready or args.sync_root is None:
                raise SnapshotError("completed-forward key requires one explicit dataset and sync root")
            _check_packed_read_authority(args.sync_root.absolute())
        single_deferred_owner = (
            args.command == "publish" and args.dataset and not args.all_ready
            and args.result_receipt is not None
        )
        batch_deferred_owner = (
            args.command == "publish" and args.all_ready and not args.dataset
            and args.batch_progress_receipt is not None
        )
        if args.defer_scan and not (single_deferred_owner or batch_deferred_owner):
            raise SnapshotError("--defer-scan requires one guarded publication with a unique result receipt, or an all-ready batch progress receipt")
        if args.batch_progress_receipt is not None:
            if args.command != "publish" or not args.all_ready or args.dataset:
                raise SnapshotError("--batch-progress-receipt requires publish --all-ready")
            if args.batch_progress_receipt.exists() or args.batch_progress_receipt.is_symlink():
                raise SnapshotError("batch progress receipt must be a new path")
        if args.after_dataset is not None and not batch_deferred_owner:
            raise SnapshotError("--after-dataset requires publish --all-ready and a new batch progress receipt")
        if args.expected_bybit_input_signature is not None:
            args.expected_bybit_input_signature = _expected_bybit_signature(
                args.expected_bybit_input_signature,
            )
            if (
                args.command != "publish" or args.dataset != "bybit"
                or args.all_ready or (args.source_lock_fd is None
                    and (args.sync_root is None or args.sync_root.resolve() != Path('/srv/stockagent-packed')))
            ):
                raise SnapshotError(
                    "--expected-bybit-input-signature requires explicit Bybit publish with its enrolled authority or an inherited lock"
                )
        if args.result_receipt is not None:
            if args.command != "publish" or not args.dataset or args.all_ready:
                raise SnapshotError("--result-receipt requires one explicit publish dataset")
            if args.result_receipt.exists() or args.result_receipt.is_symlink():
                raise SnapshotError("publication result receipt must be a new path")
            if (args.dataset == 'bybit' and (args.source_lock_fd is None or args.handoff_source_lock) and args.sync_root is not None
                    and args.sync_root.resolve() == Path('/srv/stockagent-packed')):
                phase_path = args.result_receipt.with_suffix('.progress.json')
                if os.path.lexists(phase_path):
                    raise SnapshotError('publication phase receipt must be a new path')
                phase_samples = {}

                def record_phase(event):
                    stamp = time.monotonic()
                    stage = event.get('stage')
                    clock_stage = stage
                    current = event.get('phase_completed_items')
                    total = event.get('phase_total_items')
                    if stage in {'packing_changed_small_files','installing_sealed_source_batch'} and (work := event.get('small_pack_work')):
                        clock_stage = 'packing_changed_small_files'
                        current, total = work['completed_bytes'], work['total_bytes']
                    elif stage in {'packing_changed_loose_files','installing_sealed_source_batch'} and (work := event.get('loose_file_work')):
                        clock_stage = 'packing_changed_loose_files'
                        current, total = work['processed_bytes'], work['total_bytes']
                    if stage == 'routing_and_hashing':
                        current, total = event.get('files_routed'), event.get('files_total')
                    now = datetime.now(UTC).isoformat()
                    sample = phase_samples.get(clock_stage)
                    if sample is None or (type(current) is int and (sample[1] is None or current < sample[1])):
                        sample = phase_samples[clock_stage] = (stamp, current, now)
                    eta = None
                    first = sample[1]
                    if all(type(value) is int for value in (current, total, first)) and first < current < total:
                        eta = math.ceil((total - current) * (stamp - sample[0]) / (current - first))
                    atomic_write_json(phase_path, {**event,
                        'phase_started_at_utc': sample[2], 'phase_remaining_seconds': eta, 'observed_at_utc': now}, durable=False)

                args.publication_progress = record_phase
        if args.handoff_source_lock and (args.command != 'publish' or args.dataset != 'bybit'
                or args.sync_root is None or args.sync_root.resolve() != Path('/srv/stockagent-packed')
                or args.source_lock_fd is None or args.result_receipt is None
                or args.expected_bybit_input_signature is None):
            raise SnapshotError('Bybit handoff requires the original source lock, build proof and new result receipt')
        if args.source_lock_fd is not None and (
            args.command != "publish" or not args.dataset or args.all_ready
            or args.source_lock_fd < 3
        ):
            raise SnapshotError(
                "--source-lock-fd requires one explicit publish dataset and an fd >= 3"
            )
        entries = _load_catalog(args.catalog.resolve(), True)
        if args.layout_output is not None and args.command != "layout":
            raise SnapshotError("--layout-output requires the layout command")
        if args.command == "layout":
            from stockagent.data_sync.dataset_version_layout import inventory_version_layout
            if args.all_ready or args.completed_forward_key or args.source_lock_fd is not None:
                raise SnapshotError("layout is metadata-only, not a publication or source transaction")
            result = inventory_version_layout(REPO_ROOT, entries,
                sync_root=args.sync_root.resolve() if args.sync_root else None)
            if args.dataset:
                selected_roots = [row for row in result["roots"] if row["root"] == args.dataset]
                if not selected_roots:
                    raise SnapshotError(f"unregistered data root: {args.dataset}")
                result = {**result, "roots": selected_roots, "root_count": len(selected_roots)}
            if args.layout_output is not None:
                atomic_write_json(args.layout_output, result)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
            return 0 if result["state"] == "accepted" else 1
        if args.completed_forward_key is not None:
            from stockagent.data_sync.completed_forward_publication import select_entry
            selected_family = [entry for entry in entries if entry["dataset"] == args.dataset]
            if not selected_family:
                raise SnapshotError(f"unknown catalog dataset: {args.dataset}")
            entries = [select_entry(selected_family[0], args.completed_forward_key)]
            args.dataset = str(entries[0]["dataset"])
        commands = _running_commands()
        status_sync_root = args.sync_root.resolve() if args.sync_root else None
        if args.command == "status":
            selected = entries
            if args.dataset:
                selected = [item for item in entries if item["dataset"] == args.dataset]
                if not selected:
                    raise SnapshotError(f"unknown catalog dataset: {args.dataset}")
            print(
                json.dumps(
                    {
                        "schema_version": 1,
                        "datasets": [
                            _status(item, commands, sync_root=status_sync_root)
                            for item in selected
                        ],
                    },
                    ensure_ascii=False,
                    indent=2,
                    sort_keys=True,
                )
            )
            return 0

        if args.sync_root is None:
            raise SnapshotError("publish requires --sync-root")
        if args.recover_missing_base_objects and args.all_ready:
            raise SnapshotError("missing-object recovery requires one explicit dataset")
        if bool(args.dataset) == bool(args.all_ready):
            raise SnapshotError("select exactly one dataset or --all-ready")
        selected = (
            [item for item in entries if item["dataset"] == args.dataset]
            if args.dataset
            else entries
        )
        if args.source_roots_only:
            from stockagent.data_sync.dataset_version_layout import source_root_entries
            selected = source_root_entries(REPO_ROOT, selected)
        if not selected:
            raise SnapshotError(f"unknown catalog dataset: {args.dataset}")
        receipt_source_scope = selected
        if args.after_dataset is not None:
            cursor = next((i for i, item in enumerate(selected) if item["dataset"] == args.after_dataset), None)
            if cursor is None:
                raise SnapshotError("resume cursor is not in the selected catalog scope")
            selected = selected[cursor + 1:]
        sync_root = args.sync_root.resolve()
        if args.batch_progress_receipt is not None:
            receipt_path = args.batch_progress_receipt.resolve()
            if receipt_path.is_relative_to(sync_root) or any(
                receipt_path.is_relative_to(_source_path(item).resolve()) for item in receipt_source_scope
            ):
                raise SnapshotError("batch progress receipt must stay outside cold and selected source trees")
        initialize_packed_layout(sync_root, node_id=args.node_id)
        results: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []

        def checkpoint_batch(state: str, active_dataset: str | None = None) -> None:
            if args.batch_progress_receipt is None:
                return
            atomic_write_json(args.batch_progress_receipt, {
                "contract": "catalog_publication_batch_progress_v1",
                "updated_at_utc": datetime.now(UTC).isoformat(),
                "state": state, "selected_datasets": [item["dataset"] for item in selected],
                "resume_after_dataset": args.after_dataset,
                "prior_sources_accepted_by_this_receipt": False,
                "active_dataset": active_dataset,
                "active_outcome": "unknown_check_current_head" if active_dataset else None,
                "completed_attempts": len(results) + len(skipped),
                "published": results, "skipped": skipped,
                "scan_policy": "durably_queued" if args.defer_scan else "immediate",
                "peer_convergence": "not_checked",
                "release_restore_acceptance": "not_checked",
                "all_dataset_migration_complete": False,
            })

        checkpoint_batch("running")
        for entry in selected:
            # If interrupted here, the old head plus the durable pending scan
            # remain authoritative. A missing result is never "unpublished".
            checkpoint_batch("running", str(entry["dataset"]))
            try:
                status, resolved = _publish_entry(entry, args, sync_root)
            except SourceCoordinationLockTimeout as exc:
                if not args.all_ready:
                    raise
                skipped.append({"dataset": entry["dataset"], "publish_ready": False,
                                "source_lock_busy": str(exc), "retryable": True,
                                "committed_head_outcome": "not_started_source_lock_busy"})
                checkpoint_batch("running")
                continue
            except (SnapshotError, OSError, ValueError) as exc:
                if not args.all_ready:
                    raise
                skipped.append({"dataset": entry["dataset"], "publish_ready": False,
                                "validation_or_publication_error": str(exc),
                                "committed_head_outcome": "unknown_check_current_head"})
                checkpoint_batch("running")
                continue
            if resolved is None:
                if args.all_ready:
                    skipped.append(status)
                    checkpoint_batch("running")
                    continue
                if status.get('freshness_retryable'):
                    raise SourceFreshnessExpired(status['freshness_error'])
                raise SnapshotError(
                    f"dataset {entry['dataset']} is not publish-ready: "
                    f"publish={entry['publish']} source_exists={status['source_exists']} "
                    f"active_blockers={status['active_blockers']}"
                )
            results.append(
                {
                    "dataset": entry["dataset"],
                    **({"fixed_pin": status["fixed_pin"],
                        "completed_forward_key": entry["completed_forward_key"]}
                       if "fixed_pin" in status else {}),
                    "snapshot_id": resolved.manifest["snapshot_id"],
                    "manifest_sha256": resolved.manifest_sha256,
                    "scan_policy": "durably_queued" if args.defer_scan else "immediate",
                    "inventory_sha256": resolved.manifest["archive"]["inventory"]["sha256"],
                    "source_files": resolved.manifest["source"]["files"],
                    "source_bytes": resolved.manifest["source"]["logical_bytes"],
                    **({'source_capture': status['source_capture']} if 'source_capture' in status else {}),
                    "sync_objects": resolved.manifest["archive"]["object_count"] + 1,
                    "sync_bytes": resolved.manifest["archive"]["stored_bytes"],
                    "base_snapshot_id": resolved.manifest["archive"].get(
                        "base_snapshot_id"
                    ),
                    "reused_files": resolved.manifest["archive"].get(
                        "reused_files", 0
                    ),
                    "changed_files": resolved.manifest["archive"].get(
                        "changed_files"
                    ),
                    "new_sync_objects": resolved.manifest["archive"].get(
                        "new_object_count"
                    ),
                    "new_sync_bytes": resolved.manifest["archive"].get(
                        "new_stored_bytes"
                    ),
                    **({"new_sync_objects": 0, "new_sync_bytes": 0, "changed_files": 0,
                        "reused_files": resolved.manifest["source"]["files"]}
                       if (status.get("fixed_pin", {}).get("reused") is True
                           or status.get("fixed_closed_release_reused") is True) else {}),
                    **({"fixed_closed_release_reused": True,
                        "source_storage": status["source_storage"]}
                       if status.get("fixed_closed_release_reused") is True else {}),
                }
            )
            checkpoint_batch("running")
        result_payload = {"published": results, "skipped": skipped}
        checkpoint_batch("finished")
        if args.result_receipt is not None:
            # A failure here can follow a committed head. Callers must treat a
            # missing receipt/nonzero exit as outcome unknown, not unpublished.
            if args.result_receipt.exists() or args.result_receipt.is_symlink():
                raise SnapshotError("publication result receipt must be a new path")
            atomic_write_json(args.result_receipt, result_payload)
        print(
            json.dumps(
                result_payload,
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        )
        return 0
    except SourceFreshnessExpired as exc:
        print(json.dumps({'event': 'source_publication_deferred', 'reason': 'source_freshness_expired',
                          'retryable': True, 'error': str(exc),
                          'committed_head_outcome': 'unknown_check_current_head'}), flush=True)
        return 75
    except SourceCoordinationLockTimeout as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 75
    except PackedPublicationBusy as exc:
        detail = {'stage': 'waiting_D_publication_turn', 'retryable': True, 'acceptance': False,
                  'lock_name': exc.lock_path.name if exc.lock_path is not None else None}
        if getattr(args, 'publication_progress', None) is not None:
            args.publication_progress(detail)
        print(json.dumps(detail), file=sys.stderr)
        return 75
    except _PublicationObjectCapacity as exc:
        detail = {'stage': 'capacity_deferred', 'volume': 'D', 'retryable': True, 'acceptance': False,
                  'available_bytes': exc.available, 'minimum_free_bytes': exc.reserve,
                  'requested_growth_bytes': exc.encoded_bytes}
        if getattr(args, 'publication_progress', None) is not None:
            args.publication_progress(detail)
        print(json.dumps(detail), file=sys.stderr)
        return 75
    except CapacityDeferred as exc:
        if getattr(args, 'publication_progress', None) is not None:
            args.publication_progress({'stage': 'capacity_deferred', 'acceptance': False,
                                       **{key: exc.details[key] for key in (
                                           'reason', 'available_bytes', 'minimum_free_bytes',
                                           'requested_growth_bytes', 'reserved_and_requested_growth_bytes')
                                          if key in exc.details}})
        print(f'ERROR: {exc}', file=sys.stderr)
        return 75
    except (OSError, SnapshotError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
