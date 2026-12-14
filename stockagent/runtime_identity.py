"""Portable runtime locks and source observations, independent of torch import.

Runtime versions are provenance. Numerical resume compatibility remains owned
by the canonical checkpoint contract; observing a Git checkout does not prove
which revision a previously started service loaded.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from functools import lru_cache
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import platform
import re
import stat
import subprocess
import sys
from typing import Any, Mapping


RUNTIME_IDENTITY_VERSION = 1


def enrolled_wsl_distribution(root: Path, *, environ: Mapping[str, str] | None = None) -> str:
    """Resolve missing unattended WSL identity from the existing node enrollment.

    systemd does not inherit login's WSL_DISTRO_NAME. Never choose the Windows
    default distro or guess from uname; the downstream native capacity probe
    still verifies the named distribution's registered VHDX backing volume.
    """
    environment = os.environ if environ is None else environ
    name = environment.get("WSL_DISTRO_NAME")
    if not name:
        root = Path(root).resolve()
        path = root / "configs/training_rescue.json"
        if path.is_symlink() or path.resolve().parent != root / "configs":
            raise ValueError("node WSL enrollment path differs")
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
        try:
            info = os.fstat(descriptor)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_mode & 0o022 or info.st_size > 1_000_000):
                raise ValueError("node WSL enrollment ownership/mode differs")
            os.set_blocking(descriptor, True)
            with os.fdopen(descriptor, "rb", closefd=False) as handle:
                raw = handle.read(info.st_size + 1)
            if (len(raw) != info.st_size or _release_stamp(info) != _release_stamp(os.fstat(descriptor))
                    or _release_stamp(info) != _release_stamp(path.lstat())):
                raise ValueError("node WSL enrollment changed during read")
            value = json.loads(raw)
        finally:
            os.close(descriptor)
        if (not isinstance(value, dict) or value.get("contract") != "stockagent.training_rescue.v1"
                or value.get("schema_version") != 1):
            raise ValueError("node WSL enrollment contract differs")
        name = value.get("windows_distribution")
    if not isinstance(name, str) or re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", name) is None:
        raise ValueError("node WSL enrollment is missing or invalid")
    return name


def identity_sha256(value: Any) -> str:
    body = json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(body).hexdigest()


def runtime_identity() -> dict[str, Any]:
    """Capture installed distribution versions without importing GPU libraries."""
    packages: dict[str, str] = {}
    observed_versions: dict[str, set[str]] = {}
    metadata_errors: list[dict[str, str]] = []
    non_distribution_entries: list[dict[str, str]] = []
    for distribution in metadata.distributions():
        try:
            package_metadata = distribution.metadata
            if "Name" not in package_metadata or "Version" not in package_metadata:
                raise ValueError("distribution has no name/version metadata")
            name, version = package_metadata["Name"], package_metadata["Version"]
            if not isinstance(name, str) or not name or not isinstance(version, str) or not version:
                raise ValueError("distribution has no name/version metadata")
            normalized = name.lower().replace("_", "-").replace(".", "-")
            observed_versions.setdefault(normalized, set()).add(version)
            packages.setdefault(normalized, version)
        except (OSError, ValueError, DeprecationWarning) as exc:
            # A cached third-party DistributionFinder can retain removed
            # temporary metadata. Preserve the incomplete observation rather
            # than aborting unrelated training or silently claiming a lock.
            path = Path(str(getattr(distribution, "_path", "unknown")))
            reason = None
            if path.name.endswith((".dist-info", ".egg-info")):
                try:
                    if not path.exists():
                        reason = "stale_finder_entry"
                    elif not path.is_symlink() and path.is_dir() and not any(path.iterdir()):
                        reason = "empty_directory"
                except OSError:
                    pass
            if reason is not None:
                non_distribution_entries.append({"entry": path.name, "reason": reason})
            else:
                metadata_errors.append({"entry": path.name, "error_type": type(exc).__name__})
    duplicates = {name: sorted(versions) for name, versions in observed_versions.items()
                  if len(versions) > 1}
    for name in duplicates:
        try:
            packages[name] = metadata.version(name)
        except (OSError, ValueError, DeprecationWarning) as exc:
            metadata_errors.append({"entry": name, "error_type": type(exc).__name__})
    contract = {
        "schema_version": RUNTIME_IDENTITY_VERSION,
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "machine": platform.machine(),
        "system": platform.system(),
        "packages": dict(sorted(packages.items())),
        "duplicate_distribution_versions": dict(sorted(duplicates.items())),
    }
    if metadata_errors:
        contract["metadata_errors"] = sorted(
            metadata_errors, key=lambda item: (item["entry"], item["error_type"])
        )
    if non_distribution_entries:
        contract["non_distribution_metadata_entries"] = sorted(
            non_distribution_entries, key=lambda item: (item["entry"], item["reason"])
        )
    return {**contract, "sha256": identity_sha256(contract)}


def validate_runtime_lock(expected: Mapping[str, Any], actual: Mapping[str, Any]) -> list[str]:
    """Require the exact recorded runtime; produce names, never credentials."""
    body = {key: value for key, value in expected.items() if key != "sha256"}
    if expected.get("schema_version") != RUNTIME_IDENTITY_VERSION:
        return ["unsupported runtime identity schema"]
    if not isinstance(expected.get("sha256"), str) or expected["sha256"] != identity_sha256(body):
        return ["runtime lock checksum mismatch"]
    differences = []
    if expected.get("metadata_errors") or actual.get("metadata_errors"):
        differences.append("runtime distribution metadata observation is incomplete")
    if expected.get("non_distribution_metadata_entries", []) != actual.get("non_distribution_metadata_entries", []):
        differences.append("non-distribution metadata artifact inventory differs")
    if expected.get("duplicate_distribution_versions", {}) != actual.get("duplicate_distribution_versions", {}):
        differences.append("duplicate distribution inventory differs")
    for key in ("python", "implementation", "machine", "system"):
        if expected.get(key) != actual.get(key):
            differences.append(f"{key}: expected {expected.get(key)!r}, observed {actual.get(key)!r}")
    left, right = expected.get("packages"), actual.get("packages")
    if not isinstance(left, Mapping) or not isinstance(right, Mapping):
        return differences + ["runtime packages must be objects"]
    for name in sorted(set(left) | set(right)):
        if left.get(name) != right.get(name):
            differences.append(f"package {name}: expected {left.get(name)!r}, observed {right.get(name)!r}")
    return differences


def source_identity(root: Path, *, allow_tracked_deletions: bool = False) -> dict[str, Any]:
    """Hash code and deployment inputs; refuse changing or external files."""
    root = root.resolve()
    patterns = ["stockagent/*.py", "downloader/*.py", "scripts/*.py", "scripts/*.cu", "scripts/*.sh",
                "scripts/*.ps1", "services/*.py", "services/public_dashboards/*",
                "services/*.html", "services/*.css", "services/*.js", "services/*.mjs", "services/*.ts",
                "deploy/systemd/*.in",
                "schemas/public/*.json", "package.json", "package-lock.json",
                "configs/data_sync/cache_capacity.json", "configs/data_sync/prepared_capacity.json",
                "configs/data_sync/tw_day_trade_signal_storage.json",
                "train.py", "plot_epoch_curves.py", "coda_runner.sh", "pyproject.toml", "uv.lock", "requirements*.txt", "README.md"]
    result = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", *patterns],
        cwd=root, capture_output=True, check=True,
    )
    paths = sorted(set(name for name in result.stdout.decode().split("\0") if name))
    deleted = set()
    if allow_tracked_deletions:
        deleted = set(subprocess.run(["git", "ls-files", "--deleted", "-z", "--", *patterns],
            cwd=root, capture_output=True, check=True).stdout.decode().split("\0")) - {""}
    files: dict[str, str] = {}
    for name in paths:
        if name in deleted and not (root / name).is_symlink():
            continue
        files[name] = stable_source_sha256(root, name)
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root,
                          capture_output=True, check=True, text=True).stdout.strip()
    return {"schema_version": 1, "git_head": head, "source_sha256": identity_sha256(files),
            "files": files, "scope": "repository code, public frontend assets, systemd templates and packaging metadata",
            "loaded_service_revision_verified": False,
            **({"deleted_tracked_paths": sorted(deleted)} if allow_tracked_deletions else {})}


def stable_source_sha256(root: Path, name: str) -> str:
    """Verify a regular source file without accepting path escape or mutation."""
    from pathlib import PurePosixPath

    relative = PurePosixPath(name)
    if (not name or relative.is_absolute() or ".." in relative.parts
            or "\\" in name or str(relative) != name):
        raise ValueError(f"source escapes repository: {name}")
    path = root / name
    if not path.resolve().is_relative_to(root):
        raise ValueError(f"source escapes repository: {name}")
    # A replaced FIFO must not wait for a writer before the descriptor type check.
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode):
            raise ValueError(f"source is not a regular file: {name}")
        os.set_blocking(descriptor, True)
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if _release_stamp(before) != _release_stamp(os.fstat(descriptor)):
            raise RuntimeError(f"source changed during observation: {name}")
        after = path.lstat()
    finally:
        os.close(descriptor)
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
        after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns
    ):
        raise RuntimeError(f"source changed during observation: {name}")
    return digest


def _release_stamp(info: os.stat_result) -> tuple[int, ...]:
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def read_regular_bytes(
    path: Path, *, expected: os.stat_result | None = None, empty: bool = False, maximum: int | None = None
) -> bytes:
    """Read one stable regular file. Keep the caller's /proc/PID/root view."""
    if maximum is not None and (type(maximum) is not int or maximum < 0):
        raise ValueError("invalid release input size limit")

    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode):
            raise ValueError("release input is not a regular file")
        generation = _release_stamp(before)
        if expected is not None and _release_stamp(expected) != generation:
            raise RuntimeError("release input changed before open")
        if maximum is not None and before.st_size > maximum:
            raise ValueError("oversized release input")
        if empty and before.st_size:
            raise ValueError("live input placeholder contains copied data")
        os.set_blocking(descriptor, True)
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            body = b"" if empty else stream.read(before.st_size + 1)
        if (len(body) != before.st_size or _release_stamp(os.fstat(descriptor)) != generation
                or _release_stamp(path.lstat()) != generation):
            raise RuntimeError("release input changed during read")
        return body
    finally:
        os.close(descriptor)


def verify_source_release(receipt: Path, root: Path, *, receipt_limit: int | None = None) -> dict[str, Any]:
    """Verify an existing frozen code tree without Git or data publication."""
    return _verify_source_release(receipt, root, receipt_limit, stable_source_sha256)


def _verify_source_release(receipt: Path, root: Path, receipt_limit: int | None, digest_member) -> dict[str, Any]:
    """Share all manifest checks and the bounded member queue with the sealed owner."""
    root = root.resolve()
    raw = read_regular_bytes(receipt, maximum=receipt_limit)
    value = json.loads(raw)
    if value.get("schema_version") != 1 or value.get("state") != "built":
        raise ValueError("unsupported code release receipt")
    code = value.get("code", {})
    files = code.get("files")
    bundled = value.get("source_bundle", {}).get("files")
    if not isinstance(files, dict) or not files or not isinstance(bundled, dict):
        raise ValueError("code release has no source inventory")
    if code.get("source_sha256") != identity_sha256(files):
        raise ValueError("code source inventory checksum mismatch")
    if any(bundled.get(name) != digest for name, digest in files.items()):
        raise ValueError("source bundle differs from code inventory")
    def verify_member(item):
        name,digest=item
        if digest_member(root,name)!=digest:
            raise ValueError(f"code release source mismatch: {name}")
    if len(bundled)<=8:
        for item in bundled.items():verify_member(item)
    else:
        # Full before/after signatures and every SHA remain mandatory. A
        # serialized cold inode/read queue otherwise exceeds the gateway's
        # startup window while migration is active. Bound outstanding work
        # rather than enqueueing one Future per source member.
        from itertools import islice
        pending=iter(bundled.items())
        with ThreadPoolExecutor(max_workers=8,thread_name_prefix='release-source-SHA') as pool:
            while batch:=list(islice(pending,64)):
                for _ in pool.map(verify_member,batch):pass
    return {
        "schema_version": 1,
        "receipt_sha256": hashlib.sha256(raw).hexdigest(),
        "source_sha256": code["source_sha256"],
        "git_head": code.get("git_head"),
        "source_bundle_sha256": value["source_bundle"]["sha256"],
        "selected_config": value.get("selected_config"),
        "verified_file_count": len(bundled),
        "source_files_verified": True,
        "loaded_service_revision_verified": False,
        "data_publication": False,
        "scope": "frozen files observed at startup; imported-code coverage is not proven",
    }


def verify_release_bundles(receipt: Path) -> dict[str, bool]:
    """Check retained wheel/source ZIP identity before rebuilding or extracting."""
    value = json.loads(read_regular_bytes(receipt))
    if value.get("schema_version") != 1 or value.get("state") != "built":
        raise ValueError("unsupported code release receipt")
    for kind in ("wheel", "source_bundle"):
        artifact = value[kind]
        name = artifact["file"]
        if stable_source_sha256(receipt.parent.resolve(), name) != artifact["sha256"]:
            raise ValueError(f"code release {kind} checksum mismatch")
        if (receipt.parent / name).stat().st_size != artifact["bytes"]:
            raise ValueError(f"code release {kind} size mismatch")
    return {"bundles_verified": True}


@lru_cache(maxsize=1)
def training_runtime_provenance() -> dict[str, Any]:
    """One immutable runtime observation per training process, not per epoch."""
    runtime = runtime_identity()
    torch = sys.modules.get("torch")
    cuda = getattr(getattr(torch, "version", None), "cuda", None)
    receipt = os.environ.get("STOCKAGENT_CODE_RELEASE_RECEIPT")
    source = (verify_source_release(Path(receipt), Path(__file__).resolve().parents[1])
              if receipt else None)
    return {"schema_version": 1, "runtime": runtime,
            "source_release": source, "torch_cuda_build": cuda,
            "resume_policy": "canonical_checkpoint_contract"}
