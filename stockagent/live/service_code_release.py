"""Pinned source namespaces for a live owner, not a second inference pipeline.

Keep canonical absolute paths, data, credentials and configs. Only code is
copied (never hard-linked) and bind-mounted read-only by systemd. In-process
implementation admission remains unchanged and observes the pinned files.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile

from downloader.artifact_io import atomic_write_json, atomic_write_text
from stockagent import runtime_identity as runtime
from stockagent.runtime_identity import identity_sha256, stable_source_sha256, verify_source_release

CODE_DIRS = ("stockagent", "downloader", "scripts")
ENTRYPOINT = "services/discord_bot/bot.py"
FORMAL_HISTORY_ENTRYPOINT = "train.py"
SERVICE_DIR = "services/discord_bot"
LIVE_INPUTS = ((".env", "file", True), ("markets", "directory", False),
               ("models", "directory", False), ("staged_accounts", "directory", False))
DROP_IN = Path("/etc/systemd/system/stockagent-discord-bot.service.d/stockagent-code-release.conf")
ENGINE_DROP_IN = Path("/etc/systemd/system/stockagent-tw-day-trade-simulation.service.d/stockagent-code-release.conf")
PUBLIC_DROP_IN = Path("/etc/systemd/system/stockagent-public-dashboards.service.d/stockagent-code-release.conf")
PUBLIC_ENTRYPOINT = "scripts/serve_public_dashboards.py"
ENGINE_CODE_FILES = ("scripts/run_tw_day_trade_simulation.py", "stockagent/live/quote_provider.py",
                     "stockagent/live/tw_day_trade_simulation.py")
ENVIRONMENT = "STOCKAGENT_SERVICE_CODE_RELEASE"
PROBE_INPUT_ROOTS = ("test", "services/public_dashboards", "services/tw_day_trade_dashboard",
                     "services/data_monitor_dashboard", "services/tej_dashboard")


def _owner(role: str) -> tuple[str, str, Path]:
    # An explicit allowlist, not arbitrary systemd unit/path interpolation.
    if role == "discord":
        return ("stockagent-discord-bot.service", "stockagent_2ddiscord_2dbot_2eservice", DROP_IN)
    if role == "engine":
        return ("stockagent-tw-day-trade-simulation.service",
                "stockagent_2dtw_2dday_2dtrade_2dsimulation_2eservice", ENGINE_DROP_IN)
    if role == "public":
        return ("stockagent-public-dashboards.service", "stockagent_2dpublic_2ddashboards_2eservice", PUBLIC_DROP_IN)
    raise ValueError("unknown pinned source owner")


# Same receipt ceiling as service_release_layout. Training manifests use their own bounds.
_RECEIPT_LIMIT = 8 * 1024**2


def _receipt_bytes(path: Path, expected_sha256: str | None = None) -> bytes:
    if not hasattr(runtime, "read_regular_bytes"):
        raise RuntimeError("service code requires a matching runtime_identity reader")
    body = runtime.read_regular_bytes(path, maximum=_RECEIPT_LIMIT)
    if expected_sha256 is not None and hashlib.sha256(body).hexdigest() != expected_sha256:
        raise RuntimeError("release receipt changed after verification")
    return body


def _read_source_bytes(path: Path) -> tuple[bytes, int]:
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or before.st_size > 2 * 1024**2:
            raise ValueError("source copy requires a bounded regular member")
        os.set_blocking(descriptor, True)
        with os.fdopen(descriptor, "rb", closefd=False) as stream:
            body = stream.read(before.st_size + 1)
        def _member_stamp(info):
            return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
                    info.st_size, info.st_mtime_ns, info.st_ctime_ns)

        if (len(body) != before.st_size or _member_stamp(before) != _member_stamp(os.fstat(descriptor))
                or _member_stamp(before) != _member_stamp(path.lstat())):
            raise RuntimeError("source changed during freeze")
        return body, before.st_mode
    finally:
        os.close(descriptor)


def _copy_sealed_members(source: Path, source_roots: dict[str, Path], hashes: dict[str, str],
                         *, executable: bool = True) -> None:
    """Bounded parallel copies retain every file's durable, read-only barrier.

    Serial fsyncs for thousands of independent code members needlessly wait
    for thousands of filesystem commits under concurrent acquisition. At most
    eight files/16 MiB are in flight; no source link, missing fsync, unverified
    bytes or partially constructed release is admitted by this scheduling.
    """
    for parent in sorted({(source / name).parent for name in hashes}):
        parent.mkdir(parents=True, exist_ok=True)

    def copy(name):
        original = source_roots[name] / name
        body, original_mode = _read_source_bytes(original)
        if hashlib.sha256(body).hexdigest() != hashes[name]:
            raise RuntimeError(f"source changed during freeze: {name}")
        mode = 0o555 if executable and original_mode & 0o111 else 0o444
        with (source / name).open("xb") as stream:
            stream.write(body)
            stream.flush()
            os.fchmod(stream.fileno(), mode)
            os.fsync(stream.fileno())

    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="sealed-source") as pool:
        # Iteration propagates a failed barrier; executor exit joins all owned
        # writes. A failure can leave unpublished files, never an accepted head.
        for _ in pool.map(copy, hashes):
            pass


def _seal_directory_tree(source: Path) -> None:
    directories = [source, *(path for path in source.rglob("*") if path.is_dir())]
    for path in sorted(directories, key=lambda item: len(item.parts), reverse=True):
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fchmod(descriptor, 0o555)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _seal_control_file(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not os.path.samestat(info, path.lstat()):
            raise ValueError("cannot seal a special or aliased control file")
        os.fchmod(fd, 0o444)
        os.fsync(fd)
    finally:
        os.close(fd)


def _seal_release_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fchmod(descriptor, 0o555)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def source_members(root: Path) -> list[str]:
    result = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z",
                             "--", *CODE_DIRS, f"{SERVICE_DIR}/*.py", FORMAL_HISTORY_ENTRYPOINT],
                            cwd=root, check=True, capture_output=True)
    names = sorted(set(result.stdout.decode().split("\0")) - {""})
    # Never copy ignored credentials, caches, downloads, checkpoints or artifacts.
    for name in names:
        if (any(part.startswith(".") or part == "__pycache__" for part in Path(name).parts)
                or name.endswith((".pyc", ".pyo"))):
            raise ValueError(f"non-source member in code inventory: {name}")
        info = (root / name).lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > 2 * 1024**2:
            raise ValueError(f"non-regular/oversized source member: {name}")
    if (ENTRYPOINT not in names or FORMAL_HISTORY_ENTRYPOINT not in names
            or not all(any(n.startswith(d + "/") for n in names) for d in CODE_DIRS)):
        raise ValueError("complete canonical source roots required")
    return names


def namespace_contract(root: Path) -> dict:
    return {"contract": "canonical_path_readonly_code_namespace_v3", "workspace_root": str(root),
            "directories": [*CODE_DIRS, SERVICE_DIR], "entrypoint": ENTRYPOINT,
            "live_inputs": [list(item) for item in LIVE_INPUTS],
            "live_input_source": "pid1_namespace_canonical_paths_v1",
            "mutable_data_and_configs_preserved": True}


def public_asset_members():
    from stockagent.live.dashboard_access import TW_LOCAL_ASSETS, TW_SHARED_ASSETS
    return ({"services/tw_day_trade_dashboard/"+n for n in TW_LOCAL_ASSETS | {"index.html","stock.html","market.html"}}
            | {"services/public_dashboards/"+n for n in TW_SHARED_ASSETS})


def verified_public_assets(root, spec):
    """Immutable UI is separate from Python and from the append-only paper account."""
    if not isinstance(spec, dict) or set(spec) != {"owner","files","sha256"}:
        raise ValueError("invalid public UI identity")
    names=public_asset_members()
    if (not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{12}",str(spec["owner"]))
            or not isinstance(spec["files"],dict) or set(spec["files"]) != names
            or identity_sha256(spec["files"]) != spec["sha256"]):
        raise ValueError("unexpected public UI membership or generation")
    base=root/"artifacts/operations/service_code_releases"/spec["owner"]/"public-ui"
    if base.resolve(strict=True) != base or base.stat().st_mode & 0o222:
        raise ValueError("public UI root is not sealed")
    found=set()
    for path in base.rglob("*"):
        st=path.lstat()
        if path.is_symlink() or st.st_mode & 0o222:
            raise ValueError("public UI is redirected or mutable")
        if stat.S_ISDIR(st.st_mode):
            continue
        name=path.relative_to(base).as_posix()
        if (name not in names or st.st_nlink!=1 or not stat.S_ISREG(st.st_mode)
                or hashlib.sha256(_read_source_bytes(path)[0]).hexdigest()!=spec["files"][name]):
            raise ValueError("public UI member differs from accepted bytes")
        found.add(name)
    if found != names:
        raise ValueError("public UI is incomplete")
    return base


def freeze_source(root: Path, output: Path, *, base_receipt: Path | None = None,
                  include_sources: tuple[str, ...] = (), include_root: Path | None = None,
                  public_ui_root: Path | None = None) -> Path:
    """Freeze one stable tree using the existing source-release verifier."""
    root, output = root.resolve(), output.resolve()
    allowed = root / "artifacts/operations/service_code_releases"
    if output != allowed:
        raise ValueError("service code releases belong in the private canonical release root")
    lineage = None
    ui = None
    if base_receipt is None:
        if include_sources or include_root is not None:
            raise ValueError("explicit source overlay requires a verified base release")
        names = source_members(root)
        source_roots = dict.fromkeys(names, root)
    else:
        proof = verify_frozen_source(base_receipt, root)
        base_receipt = Path(proof["receipt"])
        base = json.loads(_receipt_bytes(base_receipt, proof["receipt_sha256"]))
        ui = base.get("public_ui")
        selected = tuple(include_sources)
        if ((not selected and public_ui_root is None) or len(set(selected)) != len(selected)
                or not set(selected).issubset(source_members(root))):
            raise ValueError("overlay requires unique explicit canonical source members")
        reviewed = root
        if include_root is not None:
            reviewed = Path(include_root).absolute()
            if (reviewed.resolve(strict=True) != reviewed or not reviewed.is_dir()
                    or not reviewed.is_relative_to(root / "artifacts/operations")):
                raise ValueError("reviewed source root must be a real private operations directory")
            if any((reviewed / name).resolve(strict=True) != reviewed / name for name in selected):
                raise ValueError("reviewed source members must not be redirected")
        source_roots = dict.fromkeys(base["code"]["files"], base_receipt.parent / "source")
        source_roots.update(dict.fromkeys(selected, reviewed))
        names = sorted(source_roots)
        lineage = {"contract": "verified_base_explicit_source_overlay_v1",
                   "base_receipt": str(base_receipt),
                   "base_source_sha256": base["code"]["source_sha256"],
                   "included_sources": sorted(selected),
                   "unselected_workspace_changes_promoted": False}
        if include_root is not None:
            lineage["included_source_root"] = str(reviewed)
    before = {name: stable_source_sha256(source_roots[name], name) for name in names}
    if sum((source_roots[name] / name).stat().st_size for name in names) > 128 * 1024**2:
        raise ValueError("code release exceeds bounded source size")
    release = output / (time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex[:12])
    source = release / "source"
    source.mkdir(parents=True, mode=0o700)
    # Pin the entire entrypoint directory: a bind of bot.py alone can be
    # bypassed by an external atomic rename of the original target dentry.
    # Empty targets hold no credentials/config copies. Native nested mounts
    # reconnect the original live inputs after the code-directory mount.
    for name, kind, _readonly in LIVE_INPUTS:
        original = root / SERVICE_DIR / name
        if original.is_symlink() or (kind == "file" and not original.is_file()) or (kind == "directory" and not original.is_dir()):
            raise ValueError(f"regular live service input required: {name}")
        target = source / SERVICE_DIR / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if kind == "file":
            target.touch(mode=0o444)
            _seal_control_file(target)
        else:
            target.mkdir(mode=0o555)
    _copy_sealed_members(source, source_roots, before)
    if (before != {name: stable_source_sha256(source_roots[name], name) for name in names}
            or (base_receipt is None and names != source_members(root))):
        raise RuntimeError("source membership/content changed during freeze; unpublished release retained")
    if base_receipt is not None:
        if verify_frozen_source(base_receipt, root) != proof:
            raise RuntimeError("base receipt changed during freeze")
        if not set(include_sources).issubset(source_members(root)):
            raise RuntimeError("selected source membership changed during freeze")
    bundle = release / "source.zip"
    with zipfile.ZipFile(bundle, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for name in names:
            archive.write(source / name, name)
    _seal_control_file(bundle)
    _seal_directory_tree(source)
    files = dict(before)
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True,
                          capture_output=True, text=True).stdout.strip()
    receipt = release / "release.json"
    if public_ui_root is not None:
        reviewed_ui = Path(public_ui_root).absolute()
        if (base_receipt is None or reviewed_ui.resolve(strict=True) != reviewed_ui
                or not reviewed_ui.is_relative_to(root/"artifacts/operations")):
            raise ValueError("deploy UI only from explicit reviewed files in private operations")
        names_ui = public_asset_members()
        if any((reviewed_ui/n).resolve(strict=True)!=reviewed_ui/n for n in names_ui):
            raise ValueError("redirected public UI input")
        files_ui = {n:hashlib.sha256(_read_source_bytes(reviewed_ui/n)[0]).hexdigest() for n in sorted(names_ui)}
        if ui is None or ui["files"] != files_ui:
            dest=release/"public-ui"
            dest.mkdir(mode=0o700)
            _copy_sealed_members(dest,dict.fromkeys(names_ui,reviewed_ui),files_ui,executable=False)
            _seal_directory_tree(dest)
            ui={"owner":release.name,"files":files_ui,"sha256":identity_sha256(files_ui)}
        verified_public_assets(root,ui)
    atomic_write_json(receipt, {"schema_version": 1, "state": "built",
        "code": {"git_head": head, "files": files, "source_sha256": identity_sha256(files)},
        "source_bundle": {"file": bundle.name, "files": files,
                          "sha256": stable_source_sha256(release, bundle.name)},
        "service_namespace": namespace_contract(root),
        **({"public_ui":ui} if ui is not None else {}),
        **({"source_overlay": lineage} if lineage is not None else {})})
    _seal_control_file(receipt)
    _seal_release_directory(release)
    verify_frozen_source(receipt, root)
    return receipt


def _frozen_stamp(info: os.stat_result) -> tuple[int, ...]:
    """File identity and immutable metadata. Observing the file may change its atime."""
    directory = stat.S_ISDIR(info.st_mode)
    if info.st_mode & 0o222 or not directory and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
        raise ValueError("frozen code is mutable, linked or escaped")
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _frozen_entries(source: Path, *, pin=None):
    """One descriptor-relative pass. Never follow a substituted directory."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

    def walk(directory, expected, prefix, parent=None):
        fd = os.open(directory, flags, dir_fd=parent)
        try:
            if _frozen_stamp(os.fstat(fd)) != expected:
                raise ValueError("frozen source directory changed before traversal")
            if pin is not None:
                pin(prefix.rstrip("/"), fd)
            with os.scandir(fd) as entries:
                for entry in entries:
                    name = prefix + entry.name
                    info = entry.stat(follow_symlinks=False)
                    stamp = _frozen_stamp(info)
                    yield name, stamp
                    if stat.S_ISDIR(info.st_mode):
                        yield from walk(entry.name, stamp, name + "/", fd)
            if _frozen_stamp(os.fstat(fd)) != expected:
                raise ValueError("frozen source directory changed during traversal")
        finally:
            os.close(fd)

    initial = _frozen_stamp(source.lstat())
    yield "", initial
    yield from walk(source, initial, "")


_MAX_FROZEN_DESCRIPTORS = 128


def _can_pin_directories() -> bool:
    """Choose once, before checking any member. Leave headroom for the walk and workers."""
    import resource

    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft == resource.RLIM_INFINITY:
        return True
    try:
        used = len(os.listdir("/proc/self/fd"))
    except FileNotFoundError:
        return False
    return soft - used >= 2 * _MAX_FROZEN_DESCRIPTORS + 64


def _sealed_inventory(receipt: Path, source: Path):
    """Pin only the first walk. The final walk always reopens the named directories."""
    if _can_pin_directories():
        held = {}
        overflow = False
        with ExitStack() as stack:
            def remember(prefix, fd):
                nonlocal overflow
                if len(held) >= _MAX_FROZEN_DESCRIPTORS:
                    overflow = True
                    return
                descriptor = os.dup(fd)
                stack.callback(os.close, descriptor)
                held[prefix] = descriptor

            def digest_member(root, name):
                # The first walk constructs keys only from literal, non-followed
                # directory entries. Exact membership excludes absolute paths,
                # dot aliases, empty components, and all traversal components.
                expected = tree.get(name)
                if not expected or not stat.S_ISREG(expected[2]) or "\\" in name:
                    raise ValueError(f"source escapes repository: {name}")
                prefix, _, leaf = name.rpartition("/")
                parent = held[prefix]
                fd = os.open(leaf, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent)
                try:
                    if _frozen_stamp(os.fstat(fd)) != expected:
                        raise RuntimeError(f"source changed before observation: {name}")
                    os.set_blocking(fd, True)
                    with os.fdopen(fd, "rb", closefd=False) as stream:
                        digest = hashlib.file_digest(stream, "sha256").hexdigest()
                    if (_frozen_stamp(os.fstat(fd)) != expected
                            or _frozen_stamp(os.stat(leaf, dir_fd=parent, follow_symlinks=False)) != expected
                            or _frozen_stamp((root / name).lstat()) != expected):
                        raise RuntimeError(f"source changed during observation: {name}")
                    return digest
                finally:
                    os.close(fd)

            tree = dict(_frozen_entries(source, pin=remember))
            if not overflow:
                proof = runtime._verify_source_release(receipt, source, _RECEIPT_LIMIT, digest_member)
                return tree, proof
        # More directories than the fixed budget: close all pins before
        # selecting the original verifier. Never retry after a verification error.
    else:
        tree = dict(_frozen_entries(source))
    return tree, verify_source_release(receipt, source, receipt_limit=_RECEIPT_LIMIT)


def verify_frozen_source(receipt: Path, root: Path) -> dict:
    receipt, root = Path(receipt).absolute(), root.resolve()
    if receipt.is_symlink() or not receipt.resolve().is_relative_to(root / "artifacts/operations/service_code_releases"):
        raise ValueError("code release receipt escapes canonical private root")
    raw = _receipt_bytes(receipt)
    value = json.loads(raw)
    expected = namespace_contract(root)
    if value.get("service_namespace") != expected:
        raise ValueError("code release namespace differs from canonical owner")
    source = receipt.parent / "source"
    bundle = receipt.parent / "source.zip"
    controls = (receipt, receipt.parent, bundle)
    before = [_frozen_stamp(path.lstat()) for path in controls]
    tree, proof = _sealed_inventory(receipt, source)
    if hashlib.sha256(raw).hexdigest() != proof["receipt_sha256"]:
        raise RuntimeError("frozen source receipt changed during verification")
    actual = {name for name, stamp in tree.items() if stat.S_ISREG(stamp[2])}
    files = value["source_bundle"]["files"]
    placeholders = {f"{SERVICE_DIR}/{name}" for name, kind, _ in LIVE_INPUTS if kind == "file"}
    if actual != set(files) | placeholders or files != value["code"]["files"] or ENTRYPOINT not in files:
        raise ValueError("unrecorded/missing frozen source members")
    for name, kind, _ in LIVE_INPUTS:
        target = source / SERVICE_DIR / name
        if (kind == "file" and runtime.read_regular_bytes(target, empty=True) != b""
                or kind == "directory" and (not target.is_dir() or any(target.iterdir()))):
            raise ValueError("live input placeholder contains copied data")
    if (value["source_bundle"].get("file") != bundle.name
            or stable_source_sha256(receipt.parent.resolve(), bundle.name) != value["source_bundle"].get("sha256")):
        raise ValueError("frozen recovery bundle checksum differs")
    ui=value.get("public_ui")
    assets=({"public_ui_root":str(verified_public_assets(root,ui)), "public_ui_sha256":ui["sha256"]}
            if ui is not None else {})
    # Reopen the directories after all hashes. Account for new, missing and
    # replaced entries, including empty directories and live placeholders.
    for name, stamp in _frozen_entries(source):
        if tree.pop(name, None) != stamp:
            raise ValueError("frozen source inventory changed during verification")
    if tree or before != [_frozen_stamp(path.lstat()) for path in controls]:
        raise ValueError("frozen source inventory changed during verification")
    return {**proof, **assets, "receipt": str(receipt), "source_root": str(source)}


def mount_bindings(receipt: Path, root: Path, *, role: str = "discord") -> list[tuple[Path, Path, bool]]:
    _owner(role)
    if role == "public":
        # Pin only website Python/shell dependencies. Never add a Discord
        # credential, writable market, account or model mount to this reader.
        return [(receipt.parent / "source" / name, root / name, True) for name in CODE_DIRS]
    # Keep the /proc/1/root magic path, without resolve(): it refers to the
    # service manager's original view even after our code-directory overlay.
    # A temporary alias mount cannot supply sources: systemd validates every
    # bind source before creating the alias and rejects its missing children.
    native_root = Path("/proc/1/root") / str(root).lstrip("/")
    return [*((receipt.parent / "source" / name, root / name, True) for name in (*CODE_DIRS, SERVICE_DIR)),
            *((native_root / SERVICE_DIR / name, root / SERVICE_DIR / name, readonly)
              for name, _, readonly in LIVE_INPUTS)]


_LIVE_ENV_CONTROL = r'''
import hashlib, json, os, stat, sys
from pathlib import Path
def main():
    path, atomic_path, atomic_sha = map(str, sys.argv[1:])
    path, atomic_path = Path(path), Path(atomic_path)
    request = json.loads(sys.stdin.read(4 * 1024 * 1024 + 1))
    root = Path(request["root"])
    if (not root.is_absolute() or root.resolve() != root
            or path != root / "services/discord_bot/.env"
            or path.parent.resolve() != path.parent):
        raise ValueError("invalid native environment target")
    signature = lambda value: [value.st_dev, value.st_ino, value.st_size,
        value.st_mtime_ns, value.st_ctime_ns, value.st_nlink]
    before_stat = path.lstat()
    allowed_links = {1} if request["action"] == "replace" else {0, 1}
    if (not stat.S_ISREG(before_stat.st_mode) or before_stat.st_size > 2 * 1024 * 1024
            or before_stat.st_nlink not in allowed_links):
        raise ValueError("native environment is not a bounded unlinked regular file")
    before = path.read_bytes()
    before_sha = hashlib.sha256(before).hexdigest()
    if signature(path.lstat()) != signature(before_stat):
        raise RuntimeError("native environment changed during inspection")
    result = {"status": "inspected", "sha256": before_sha,
        "signature": signature(before_stat), "mode": stat.S_IMODE(before_stat.st_mode)}
    if request["action"] == "replace":
        if (request["expected_sha256"] != before_sha
                or request["expected_signature"] != signature(before_stat)):
            raise RuntimeError("native environment generation changed before scoped update")
        info = atomic_path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o222
                or info.st_nlink != 1 or info.st_size > 2 * 1024 * 1024):
            raise ValueError("atomic writer is not sealed")
        body = atomic_path.read_bytes()
        if hashlib.sha256(body).hexdigest() != atomic_sha:
            raise RuntimeError("sealed atomic writer source differs")
        namespace = {"__file__": str(atomic_path), "__name__": "_stockagent_env_atomic"}
        exec(compile(body, str(atomic_path), "exec"), namespace)
        text = request["text"]
        if not isinstance(text, str) or len(text.encode()) > 2 * 1024 * 1024:
            raise ValueError("scoped environment update is too large")
        if signature(path.lstat()) != signature(before_stat):
            raise RuntimeError("native environment changed before atomic replacement")
        namespace["atomic_write_text"](path, text, durable=True, mode=0o600)
        after = path.read_bytes()
        if after != text.encode():
            raise RuntimeError("native environment readback differs")
        result.update(status="replaced", sha256=hashlib.sha256(after).hexdigest(),
            signature=signature(path.lstat()), mode=stat.S_IMODE(path.stat().st_mode))
    elif request["action"] != "inspect":
        raise ValueError("unknown native environment control operation")
    print(json.dumps(result))
try:
    main()
except Exception as error:
    print(json.dumps({"status": "failed", "error_type": type(error).__name__, "error": str(error)}))
    raise SystemExit(1)
'''


def control_live_env(root: Path, *, action: str = "inspect", namespace_pid: int = 1,
                     text: str | None = None, expected_bytes: bytes | None = None,
                     expected_signature: list[int] | None = None) -> dict:
    """Inspect a role's env inode or atomically update only the manager input.

    No credentials appear in argv, stdout or receipts. Replacement uses the
    existing sealed atomic writer, with content and generation compare-and-set.
    Entering the manager mount namespace AND root is required: a /proc/root
    alias alone can still resolve a file bind mount and fail with EBUSY.
    """
    root = Path(root).absolute()
    if (action not in {"inspect", "replace"} or type(namespace_pid) is not int
            or namespace_pid < 1 or (action == "replace" and namespace_pid != 1)):
        raise ValueError("invalid native environment control scope")
    selected = os.environ.get(ENVIRONMENT)
    if selected:
        receipt = Path(selected)
        value = json.loads(_receipt_bytes(receipt))
        atomic_path = receipt.parent / "source/downloader/artifact_io.py"
        atomic_sha = value["code"]["files"]["downloader/artifact_io.py"]
    elif action == "inspect":
        # Ordinary read-only CLI inspection needs no code-export authority.
        # Replacement still requires a sealed canonical atomic writer.
        atomic_path, atomic_sha = Path("/unused-readonly-env-inspection"), ""
    else:
        raise ValueError("native environment replacement requires a sealed operator")
    request = {"root": str(root), "action": action}
    if action == "replace":
        if expected_bytes is None or expected_signature is None or text is None:
            raise ValueError("native environment replacement requires its before-image")
        request.update(text=text, expected_sha256=hashlib.sha256(expected_bytes).hexdigest(),
                       expected_signature=list(expected_signature))
    result = subprocess.run(["nsenter", "--target=" + str(namespace_pid), "--mount", "--root",
        "--wdns=/", "--", sys.executable, "-c", _LIVE_ENV_CONTROL,
        str(root / SERVICE_DIR / ".env"), str(atomic_path), atomic_sha],
        input=json.dumps(request), text=True, capture_output=True, timeout=60)
    try:
        response = json.loads(result.stdout)
    except ValueError as error:
        raise RuntimeError("native environment control returned no valid receipt") from error
    if result.returncode or response.get("status") not in {"inspected", "replaced"}:
        raise RuntimeError("native environment control failed: " + str(response.get("error", "unverified")))
    return response


_DEPLOYMENT_ENV_VIEW_REPLACE = r'''
import ctypes, json, os, sys
target, tree = os.fsencode(sys.argv[1]), int(sys.argv[2])
expected = tuple(json.loads(sys.argv[3]))
libc = ctypes.CDLL(None, use_errno=True)
libc.open_tree.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
libc.open_tree.restype = ctypes.c_int
libc.move_mount.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
libc.move_mount.restype = ctypes.c_int
class Attr(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint64) for name in ('attr_set', 'attr_clr', 'propagation', 'userns_fd')]
libc.mount_setattr.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint, ctypes.POINTER(Attr), ctypes.c_size_t]
libc.mount_setattr.restype = ctypes.c_int
libc.umount2.argtypes = [ctypes.c_char_p, ctypes.c_int]
libc.umount2.restype = ctypes.c_int
def checked(value, phase):
    if value < 0:
        raise OSError(ctypes.get_errno(), phase)
    return value
identity = lambda info:(info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)
if identity(os.fstat(tree)) != expected:
    raise RuntimeError('prepared_env_descriptor_identity_differs')
current = os.open(target, os.O_PATH | os.O_CLOEXEC)
attached = revealed = False
try:
    # Prepare RO/private BEFORE attaching. A deleted old root cannot be cloned
    # or moved: BENEATH stages its replacement without an empty or RW interval.
    attr = Attr(1, 0, 1 << 18, 0)
    checked(libc.mount_setattr(current, b'', 0x1000, ctypes.byref(attr), ctypes.sizeof(attr)), 'private_current_env_view')
    # PRE_ATTACH_VALIDATION
    checked(libc.move_mount(tree, b'', current, b'', 0x4 | 0x40 | 0x200), 'attach_beneath_current_env_view')
    attached = True
    checked(libc.umount2(target, 2), 'reveal_prepared_env_view')
    revealed = True
    after = os.stat(target)
    if identity(after) != expected or not os.statvfs(target).f_flag & os.ST_RDONLY:
        raise RuntimeError('env_view_mount_readback_differs')
    print(json.dumps({'read_only': True, 'device':after.st_dev, 'inode':after.st_ino,
                      'replacement':'prepared_readonly_mount_beneath_then_reveal_v1'}))
finally:
    if attached and not revealed:
        checked(libc.umount2(os.fsencode('/proc/self/fd/'+str(tree)), 2), 'discard_unrevealed_env_view')
    os.close(current)
    os.close(tree)
'''


def _prepare_readonly_env_view(fd: int) -> int:
    """Clone in the source's current namespace, then pass a detached RO tree."""
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    libc.open_tree.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    libc.open_tree.restype = ctypes.c_int
    class Attr(ctypes.Structure):
        _fields_ = [(name, ctypes.c_uint64) for name in ("attr_set", "attr_clr", "propagation", "userns_fd")]
    libc.mount_setattr.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint,
                                  ctypes.POINTER(Attr), ctypes.c_size_t]
    libc.mount_setattr.restype = ctypes.c_int
    tree = libc.open_tree(fd, b"", 1 | os.O_CLOEXEC | 0x1000)
    if tree < 0:
        raise OSError(ctypes.get_errno(), "prepare_source_namespace_env_view")
    attr = Attr(1, 0, 1 << 18, 0)
    if libc.mount_setattr(tree, b"", 0x1000, ctypes.byref(attr), ctypes.sizeof(attr)) < 0:
        error = ctypes.get_errno()
        os.close(tree)
        raise OSError(error, "prepare_readonly_private_env_view")
    return tree


def _env_without_deployment_warm_window(raw: bytes) -> bytes:
    """Ignore only this non-secret, bounded control key, not other env data."""
    pattern = re.compile(rb"^[ \t]*(?:export[ \t]+)?STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL[ \t]*=")
    lines = raw.splitlines(keepends=True)
    matches = [line for line in lines if pattern.match(line)]
    if len(matches) > 1:
        raise ValueError("duplicate deployment warmup control key")
    return b"".join(line for line in lines if not pattern.match(line))


def rebind_deployment_warm_env_view(root: Path, *, role: str, expected_python_pid: int,
                                  expected_manager_sha256: str) -> dict:
    """Repair a live env bind after ONLY a bounded warm-window key update.

    Atomic env replacement correctly leaves existing file bind mounts on their
    old inode. Reconnect that one read-only view, without restarting either
    trading owner. Every other byte (including credentials) must be identical.
    The current manager inode is held by an FD across the namespace operation;
    retain the original native FD for byte validation. No file content is written.
    """
    import stat
    from datetime import datetime
    from zoneinfo import ZoneInfo

    root = Path(root).absolute()
    if role not in {"discord", "engine"} or root.resolve() != root:
        raise ValueError("warm env refresh requires an explicit native trading owner")
    if type(expected_python_pid) is not int or expected_python_pid <= 1:
        raise ValueError("warm env refresh requires its exact Python owner")
    if re.fullmatch(r"[0-9a-f]{64}", expected_manager_sha256) is None:
        raise ValueError("warm env refresh requires a verified manager SHA")
    now = datetime.now(ZoneInfo("Asia/Taipei"))
    if not (now.hour < 7 or (now.hour, now.minute) >= (13, 40)):
        raise ValueError("warm env refresh is restricted to offhours")
    if native_owner_pid(root, role=role) != expected_python_pid:
        raise RuntimeError("native owner changed before env refresh")
    target = root / SERVICE_DIR / ".env"
    # This local view belongs to the operator namespace. A /proc/1/root FD
    # belongs to another mount namespace and cannot be cloned by open_tree.
    # Reject a stale operator bind against the manager's canonical inspection.
    manager = target
    admitted_manager = control_live_env(root)
    native = Path(f"/proc/{expected_python_pid}/root") / str(target).lstrip("/")
    signature = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
    descriptors = []
    try:
        bodies, facts = [], []
        for path in (manager, native):
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            descriptors.append(fd)
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_size > 2 * 1024**2:
                raise ValueError("native env is not a bounded regular file")
            raw = os.pread(fd, before.st_size + 1, 0)
            if len(raw) != before.st_size or signature(before) != signature(os.fstat(fd)):
                raise RuntimeError("native env changed while verifying")
            bodies.append(raw)
            facts.append(signature(before))
        if hashlib.sha256(bodies[0]).hexdigest() != expected_manager_sha256:
            raise RuntimeError("manager env differs from admitted restoration")
        if list(facts[0]) != admitted_manager["signature"][:5]:
            raise RuntimeError("operator env view is stale; use a fresh operator namespace")
        if _env_without_deployment_warm_window(bodies[0]) != _env_without_deployment_warm_window(bodies[1]):
            raise ValueError("undeclared native env differences; no rebind allowed")
        if signature(manager.stat()) != facts[0] or native_owner_pid(root, role=role) != expected_python_pid:
            raise RuntimeError("manager generation or owner changed before env refresh")

        def bind(fd):
            tree = _prepare_readonly_env_view(fd)
            try:
                subprocess.run(["nsenter", "--target=" + str(expected_python_pid), "--mount", "--root",
                    "--wdns=/", "--", sys.executable, "-B", "-c", _DEPLOYMENT_ENV_VIEW_REPLACE,
                    str(target), str(tree), json.dumps(list(facts[0]))], pass_fds=(tree,),
                    check=True, capture_output=True, text=True, timeout=15)
            finally:
                os.close(tree)

        rebound = facts[0][:2] != facts[1][:2]
        if rebound:
            try:
                bind(descriptors[0])
                if (signature(native.stat()) != facts[0] or signature(manager.stat()) != facts[0]
                        or native_owner_pid(root, role=role) != expected_python_pid):
                    raise RuntimeError("native env rebind generation differs")
                mounts = Path(f"/proc/{expected_python_pid}/mountinfo").read_text().splitlines()
                entries = [row.split() for row in mounts if row.split()[4] == str(target)]
                if not entries or "ro" not in entries[-1][5].split(","):
                    raise RuntimeError("native env rebind is not read-only")
            except BaseException:
                # A rejected/pre-attach operation leaves the old visible view.
                # A later manager/owner race stays an explicit failure; never
                # rewrite or rebind credentials to conceal that new generation.
                raise
        else:
            mounts = Path(f"/proc/{expected_python_pid}/mountinfo").read_text().splitlines()
            entries = [row.split() for row in mounts if row.split()[4] == str(target)]
            if not entries or "ro" not in entries[-1][5].split(","):
                raise RuntimeError("existing native env view is not read-only")
        return {"role": role, "python_pid": expected_python_pid, "rebound": rebound,
                "manager_sha256": expected_manager_sha256,
                "native_previous_sha256": hashlib.sha256(bodies[1]).hexdigest(),
                "manager_generation": list(facts[0]), "read_only": True,
                "other_env_bytes_identical": True, "file_content_written": False,
                "service_restarted": False}
    finally:
        for fd in descriptors:
            os.close(fd)


def render_drop_in(receipt: Path, root: Path, *, role: str = "discord") -> str:
    _owner(role)
    for path in (receipt, root):
        if re.fullmatch(r"/[A-Za-z0-9_./-]+", str(path)) is None:
            raise ValueError("namespace requires an unambiguous absolute systemd path")
    label = {"discord": "Discord", "engine": "day-trade engine", "public": "public gateway"}[role]
    lines = [f"# Qualified {label} code release; data/config/env paths remain live.", "[Service]",
             "PrivateMounts=yes", 'Environment="PYTHONDONTWRITEBYTECODE=1"',
             f'Environment="{ENVIRONMENT}={receipt}"']
    if role == "public":
        lines.append('Environment="STOCKAGENT_PUBLIC_PINNED_SOURCE=1"')
    lines += [f'{"BindReadOnlyPaths" if readonly else "BindPaths"}={source}:{target}'
              for source, target, readonly in mount_bindings(receipt, root, role=role)]
    return "\n".join(lines) + "\n"


def configured_release(root: Path, drop_in: Path | None = None, *, role: str = "discord") -> Path | None:
    default = _owner(role)[2]
    drop_in = default if drop_in is None else drop_in
    try:
        info = drop_in.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_size > 64 * 1024:
        raise ValueError("unknown service code namespace control file")
    body = _read_source_bytes(drop_in)[0].decode("utf-8")
    match = re.search(r'^Environment="' + ENVIRONMENT + r'=([^"\n]+)"$', body, re.M)
    if match is None or body != render_drop_in(Path(match[1]), root, role=role):
        raise ValueError("unknown or modified service code namespace drop-in")
    return Path(match[1])


def verify_unit_bindings(receipt: Path, root: Path, *, role: str = "discord") -> dict:
    """Read parsed manager properties: syntax validity is not mount validity."""
    expected = {(str(source), str(target), readonly) for source, target, readonly in mount_bindings(receipt, root, role=role)}
    return _verify_bindings(root, role, expected)


def _verify_bindings(root, role, expected):
    bus_unit = _owner(role)[1]
    actual = []
    for readonly in (False, True):
        result = subprocess.run(["busctl", "--system", "--json=short", "get-property",
            "org.freedesktop.systemd1", "/org/freedesktop/systemd1/unit/" + bus_unit,
            "org.freedesktop.systemd1.Service", "BindReadOnlyPaths" if readonly else "BindPaths"],
            check=True, capture_output=True, text=True, timeout=10)
        value = json.loads(result.stdout)
        if not isinstance(value, dict) or value.get("type") != "a(ssbt)" or not isinstance(value.get("data"), list):
            raise ValueError("unknown parsed systemd bind-path schema")
        for row in value["data"]:
            if (not isinstance(row, list) or len(row) != 4 or not all(isinstance(p, str) for p in row[:2])
                    or type(row[2]) is not bool or type(row[3]) is not int or not 0 <= row[3] < 2**64):
                raise ValueError("malformed parsed systemd bind path")
            source, target, ignore_missing, flags = row
            binding = (source, target, readonly)
            overlaps = any(Path(target).is_relative_to(root / name) or (root / name).is_relative_to(Path(target))
                           for name in (*CODE_DIRS, SERVICE_DIR))
            # Our renderer uses the systemd default rbind (Linux MS_REC).
            if overlaps and (binding not in expected or ignore_missing or flags != 16384):
                raise ValueError("unapproved/optional parsed systemd code/live-input mount")
            actual.append(binding)
    if any(actual.count(binding) != 1 for binding in expected):
        raise ValueError("parsed systemd bind sources/targets differ from the verified release")
    return {"parsed_unit_bindings_verified": True, "verified_bindings": len(expected)}


def verify_configured_bindings(receipt: Path | None, root: Path, drop_in: Path | None = None, *,
                               role: str = "discord") -> dict:
    """Bracket the two non-secret manager properties with exact on-disk pin checks."""
    if configured_release(root, drop_in, role=role) != receipt:
        raise ValueError("unit pin differs before parsed mount readback")
    proof = (verify_unit_bindings(receipt, root, role=role) if receipt is not None
             else _verify_bindings(root, role, set()))
    if configured_release(root, drop_in, role=role) != receipt:
        raise ValueError("unit pin changed during parsed mount readback")
    return proof


def _public_transition(
    current: Path | None, candidate: Path, *, rollback_from: Path | None = None, candidate_sha256: str | None = None
) -> str | None:
    """The offline planner verifies both endpoints itself. Installation also pins the preview."""
    if rollback_from is not None and current != rollback_from:
        raise ValueError("public rollback no longer owns the installed candidate")
    if current is None or (current == candidate and rollback_from is None):
        return None
    current_bytes = _receipt_bytes(current)
    current_release = json.loads(current_bytes)
    if rollback_from is not None:
        if (current_release.get("source_overlay") or {}).get("base_receipt") != str(candidate):
            raise ValueError("public rollback is not to the installed candidate's base")
    else:
        next_release = json.loads(_receipt_bytes(candidate, candidate_sha256))
        if (next_release.get("source_overlay") or {}).get("base_receipt") != str(current):
            raise ValueError("public base changed: rebase the reviewed members and requalify")
        if current_release.get("public_ui") and not next_release.get("public_ui"):
            raise ValueError("public candidate silently drops the approved UI")
    return hashlib.sha256(current_bytes).hexdigest() if candidate_sha256 is not None else None


_UNSPECIFIED_PIN = object()


def install_drop_in(receipt: Path, root: Path, drop_in: Path | None = None, *, role: str = "discord",
                    verification_timeout_seconds: int = 30, rollback_from: Path | None = None,
                    expected_previous=_UNSPECIFIED_PIN) -> dict:
    """Compare the reviewed pin under the directory lock. Explicit None requires absence."""
    if type(verification_timeout_seconds) is not int or not 1 <= verification_timeout_seconds <= 600:
        raise ValueError('unit verification timeout must be within 1..600 seconds')
    unit_name, _, default = _owner(role)
    drop_in = default if drop_in is None else drop_in
    candidate_sha256 = verify_frozen_source(receipt, root)["receipt_sha256"]
    if role != "public" and rollback_from is not None:
        raise ValueError("public rollback provided for a different role")
    # All cooperating install paths lock the stable directory, not the replaced inode.
    drop_in.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(drop_in.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        previous = configured_release(root, drop_in, role=role)
        if expected_previous is not _UNSPECIFIED_PIN and previous != expected_previous:
            raise ValueError("unit pin differs from the reviewed previous version")
        current_sha256 = None
        if role == "public":
            current_sha256 = _public_transition(
                previous, receipt, candidate_sha256=candidate_sha256, rollback_from=rollback_from
            )
        return _install_verified_pin(receipt, root, drop_in, role, unit_name, verification_timeout_seconds,
                                     previous=previous, candidate_sha256=candidate_sha256, current_sha256=current_sha256)
    finally:
        os.close(fd)


def _install_verified_pin(receipt, root, drop_in, role, unit_name, verification_timeout_seconds, *,
                          previous, candidate_sha256, current_sha256):
    # Keep the same baseline for transition checks, preview, installation and rollback.
    body = render_drop_in(receipt, root, role=role)
    # Validate the effective unit before changing its persistent configuration.
    unit = subprocess.run(["systemctl", "cat", "--no-pager", unit_name],
                          check=True, capture_output=True, text=True, timeout=10).stdout
    retained, own_section = [], False
    for line in unit.splitlines(keepends=True):
        if line.startswith("# /"):
            own_section = line.rstrip() == f"# {drop_in}"
        if not own_section:
            retained.append(line)
    with tempfile.TemporaryDirectory(prefix=role + "-unit-check-") as temporary:
        preview = Path(temporary) / unit_name
        preview.write_text("".join(retained) + "\n" + body)
        subprocess.run(["systemd-analyze", "verify", str(preview)], check=True,
                       capture_output=True, text=True, timeout=verification_timeout_seconds)
    drop_in.parent.mkdir(parents=True, exist_ok=True)
    if configured_release(root, drop_in, role=role) != previous:
        raise ValueError("unit configuration changed during candidate verification")
    # The preview may take minutes. Recheck the inputs before the first persistent write.
    if current_sha256 is not None:
        _receipt_bytes(previous, current_sha256)
    _receipt_bytes(receipt, candidate_sha256)
    try:
        atomic_write_text(drop_in, body, durable=True)
    except OSError as error:
        # A failed directory fsync may follow a completed rename.
        error.unit_rollback_verified = False
        raise
    try:
        subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=verification_timeout_seconds)
        return verify_configured_bindings(receipt, root, drop_in, role=role)
    except (OSError, subprocess.SubprocessError, ValueError, RuntimeError) as error:
        # Preserve the original failure. This marker proves only the restored
        # pin (or absence) and parsed mounts, never running service readiness.
        error.unit_rollback_verified = False
        error.unit_rollback_had_pin = previous is not None
        try:
            if configured_release(root, drop_in, role=role) != receipt:
                raise ValueError("another unit version owns rollback")
            if previous is None:
                drop_in.unlink()
                descriptor = os.open(drop_in.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
            else:
                atomic_write_text(drop_in, render_drop_in(previous, root, role=role), durable=True)
            subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=verification_timeout_seconds)
            if previous is not None:
                verify_frozen_source(previous, root)
            verify_configured_bindings(previous, root, drop_in, role=role)
        except Exception as rollback_error:
            error.add_note(f"unit rollback unverified ({type(rollback_error).__name__})")
        else:
            error.unit_rollback_verified = True
        raise


def frozen_generation(receipt: Path) -> tuple:
    """Cheap invalidation after full SHA verification, including new members."""
    source = receipt.parent / "source"
    paths = [receipt.parent, receipt, receipt.parent / "source.zip", source, *sorted(source.rglob("*"))]
    return tuple((str(path), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns,
                  info.st_ctime_ns, info.st_mode, info.st_nlink)
                 for path in paths for info in [path.lstat()])


def freeze_probe_inputs(root: Path, *, roots: tuple[str, ...] = PROBE_INPUT_ROOTS,
                        include_files: tuple[str, ...] | None = None,
                        include_root: Path | None = None) -> Path:
    """Pin verification-only tests/assets, never native code or live data.

    A source release alone cannot make a browser acceptance repeatable if its
    tests and static files are still edited concurrently. Keep this separately
    fingerprinted capsule out of native mount_bindings and code identity.
    Only Git-visible, regular, bounded members of explicit safe roots enter it.
    """
    root = root.resolve()
    if not roots or len(set(roots)) != len(roots) or not set(roots).issubset(PROBE_INPUT_ROOTS):
        raise ValueError("unsupported verification input roots")
    selected = None if include_files is None else tuple(include_files)
    reviewed = root
    if include_root is not None:
        reviewed = Path(include_root).absolute()
        if (selected is None or reviewed.resolve(strict=True) != reviewed or not reviewed.is_dir()
                or not reviewed.is_relative_to(root/'artifacts/operations')):
            raise ValueError('reviewed verification inputs require explicit members and a real private operations root')
    if selected is not None and (not selected or len(set(selected)) != len(selected)
            or any(not isinstance(name, str) or Path(name).as_posix() != name
                   or Path(name).is_absolute() or ".." in Path(name).parts
                   or not any(name.startswith(prefix + "/") for prefix in roots)
                   for name in selected)):
        raise ValueError("invalid explicit verification input members")

    def members():
        result = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z",
                                 "--", *roots], cwd=root, check=True, capture_output=True)
        names = sorted(set(result.stdout.decode().split("\0")) - {""})
        if selected is not None:
            if not set(selected).issubset(names):
                raise ValueError("explicit verification input is not Git-visible")
            # Pin only the declared dependency closure. Unrelated new tests or
            # assets cannot change this probe's identity. Missing dependencies
            # still fail inside the read-only mount; never fall through to a
            # mutable test directory for an undeclared import.
            names = sorted(selected)
        if not names or len(names) > 10_000:
            raise ValueError("verification input membership exceeds bounds")
        return names

    names = members()
    before, total = {}, 0
    for name in names:
        path = reviewed / name
        info = path.lstat()
        if (not any(name.startswith(prefix + "/") for prefix in roots)
                or any(part.startswith(".") or part == "__pycache__" for part in Path(name).parts)
                or path.resolve() != path or not stat.S_ISREG(info.st_mode) or info.st_size > 2 * 1024**2):
            raise ValueError("verification inputs must be regular bounded public test/assets")
        total += info.st_size
        before[name] = hashlib.sha256(_read_source_bytes(path)[0]).hexdigest()
    if total > 128 * 1024**2:
        raise ValueError("verification input bytes exceed bounds")
    directory = root / "artifacts/operations/service_probe_inputs" / (
        time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex[:12])
    source = directory / "source"
    source.mkdir(parents=True, mode=0o700)
    for prefix in roots:
        (source / prefix).mkdir(parents=True, exist_ok=True)
    _copy_sealed_members(source, dict.fromkeys(names, reviewed), before, executable=False)
    if names != members() or before != {name: hashlib.sha256(_read_source_bytes(reviewed / name)[0]).hexdigest() for name in names}:
        raise RuntimeError("verification inputs changed during freeze")
    _seal_directory_tree(source)
    receipt = directory / "receipt.json"
    payload = {"contract": "readonly_verification_inputs_v1", "workspace_root": str(root),
        "roots": list(roots), "files": before, "sha256": identity_sha256(before),
        "native_code_or_live_data": False}
    if selected is not None:
        payload["selection"] = {"contract": "explicit_git_visible_dependency_members_v1",
                                "files": sorted(selected)}
    atomic_write_json(receipt, payload)
    _seal_control_file(receipt)
    _seal_release_directory(directory)
    verify_probe_inputs(receipt, root)
    return receipt


def verify_probe_inputs(receipt: Path, root: Path) -> dict:
    root, receipt = root.resolve(), receipt.absolute()
    allowed = root / "artifacts/operations/service_probe_inputs"
    if (receipt.resolve() != receipt or receipt.parent.parent != allowed or receipt.name != "receipt.json"
            or not stat.S_ISREG(receipt.lstat().st_mode) or receipt.stat().st_mode & 0o222):
        raise ValueError("invalid verification input receipt")
    value = json.loads(_receipt_bytes(receipt))
    roots, files = value.get("roots"), value.get("files")
    if (value.get("contract") != "readonly_verification_inputs_v1" or value.get("workspace_root") != str(root)
            or value.get("native_code_or_live_data") is not False
            or not isinstance(roots, list) or not roots or len(set(roots)) != len(roots)
            or not set(roots).issubset(PROBE_INPUT_ROOTS) or not isinstance(files, dict)
            or not files or len(files) > 10_000 or identity_sha256(files) != value.get("sha256")):
        raise ValueError("invalid verification input identity")
    if "selection" in value and value["selection"] != {
            "contract": "explicit_git_visible_dependency_members_v1", "files": sorted(files)}:
        raise ValueError("invalid explicit verification input identity")
    source, observed = receipt.parent / "source", {}
    total = 0
    for path in [source, *sorted(source.rglob("*"))]:
        info = path.lstat()
        if path.is_symlink() or path.resolve() != path or info.st_mode & 0o222:
            raise ValueError("verification inputs are mutable or aliased")
        if stat.S_ISDIR(info.st_mode):
            continue
        name = path.relative_to(source).as_posix()
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 2 * 1024**2
                or not any(name.startswith(prefix + "/") for prefix in roots)):
            raise ValueError("unexpected verification input")
        total += info.st_size
        observed[name] = hashlib.sha256(_read_source_bytes(path)[0]).hexdigest()
    if total > 128 * 1024**2 or observed != files or not all((source / prefix).is_dir() for prefix in roots):
        raise ValueError("verification input contents differ")
    proof = {"receipt": str(receipt), "sha256": value["sha256"], "roots": roots,
             "files": files, "native_code_or_live_data": False}
    if "selection" in value:
        proof["selection"] = value["selection"]
    return proof


def run_in_namespace(receipt: Path, root: Path, arguments: list[str], *, timeout: float = 60,
                     measurement_role: str = "probe", verification_inputs: Path | None = None,
                     mount_role: str = "discord", verify_formal_entrypoint: bool = False,
                     measure_wsl_backing: bool = False):
    """Verify through the same systemd mount implementation as the native owner.

    Transient probes never run bot/model/quote services. Their bounded lifetime
    also prevents an interrupted verifier from becoming an orphaned owner.
    """
    # Validation accepts a relative operator path but returns the canonical
    # absolute receipt. Use that same verified identity for systemd bindings;
    # do not validate one spelling and then pass relative mount sources.
    # Keep receipt symlink rejection in the verifier (no premature resolve()).
    if measurement_role not in {"probe", "lakehouse"}:
        raise ValueError("unknown temporary namespace measurement role")
    if mount_role not in {"discord", "public"}:
        raise ValueError("unknown temporary source mount role")
    proof = verify_frozen_source(receipt, root)
    receipt, root = Path(proof["receipt"]), root.resolve()
    # The native resource comparator admits only its dedicated engineering
    # cgroup. Preserve that gate inside an immutable-code measurement too.
    prefix = ("stockagent-agent-lakehouse-source-wave-probe-" if measurement_role == "lakehouse"
              else "stockagent-code-probe-")
    command = ["systemd-run", "--wait", "--collect", "--pipe", "--quiet",
               "--unit=" + prefix + uuid.uuid4().hex,
               "--property=PrivateMounts=yes", "--property=WorkingDirectory=" + str(root),
               "--property=RuntimeMaxSec=" + str(timeout),
               "--property=Environment=PYTHONDONTWRITEBYTECODE=1",
               "--property=Environment=" + ENVIRONMENT + "=" + str(receipt)]
    # systemd's default PATH omits caller runtime tools such as WSL's NVIDIA
    # driver/Windows adapters. Pass one structured --setenv argument, including
    # paths with spaces, without copying credentials or the whole environment.
    if "PATH" in os.environ:
        command.append("--setenv=PATH=" + os.environ["PATH"])
    if measure_wsl_backing and "microsoft" in Path("/proc/sys/kernel/osrelease").read_text().lower():
        # A systemd transient unit does not inherit the caller's verified WSL
        # transport. Pass ONLY that socket, not credentials or a cached byte
        # count. The pinned reader still independently resolves the distro,
        # actual Windows backing volume, free bytes and its full reserve.
        from stockagent.data_sync.windows_cold_io import _windows_process_environment
        environment = _windows_process_environment()
        bridge = (environment or {}).get("WSL_INTEROP")
        if not bridge or not Path(bridge).is_socket():
            raise ValueError("verified Windows capacity transport unavailable")
        command.append("--setenv=WSL_INTEROP=" + bridge)
    bindings = mount_bindings(receipt, root, role=mount_role)
    if verify_formal_entrypoint:
        if measurement_role != "probe" or mount_role != "discord":
            raise ValueError("formal trainer readback requires an isolated Discord probe")
        # The worker explicitly execs these verified bytes. A pytest/import
        # probe must see the same bytes at the canonical __file__ too.
        name = FORMAL_HISTORY_ENTRYPOINT
        if name not in json.loads(_receipt_bytes(receipt, proof["receipt_sha256"]))["code"]["files"]:
            raise ValueError("no frozen trainer for formal verification")
        bindings.append((receipt.parent / "source" / name, root / name, True))
    inputs = verify_probe_inputs(verification_inputs, root) if verification_inputs is not None else None
    if inputs is not None:
        source = Path(inputs["receipt"]).parent / "source"
        bindings.extend((source / name, root / name, True) for name in inputs["roots"])
    for readonly in (False, True):
        pairs = " ".join(f"{source}:{target}" for source, target, ro in bindings if ro == readonly)
        if pairs:
            command += ["--property=" + ("BindReadOnlyPaths=" if readonly else "BindPaths=") + pairs]
    result = subprocess.run([*command, sys.executable, *arguments], cwd=root,
                            capture_output=True, text=True, timeout=timeout + 5)
    # The probe's own mounts are read-only, but a privileged process in a
    # different namespace can still alter the on-disk release. A successful
    # child therefore proves nothing about the same bytes unless the complete
    # release is independently revalidated after the child exits as well.
    try:
        source_after = verify_frozen_source(receipt, root)
    except (OSError, ValueError, RuntimeError) as exc:
        raise RuntimeError("frozen source changed during namespace probe") from exc
    if source_after != proof:
        raise RuntimeError("frozen source identity changed during namespace probe")
    if inputs is not None and verify_probe_inputs(Path(inputs["receipt"]), root) != inputs:
        raise RuntimeError("verification inputs changed during namespace probe")
    return result


def namespace_identity(receipt: Path, root: Path, *, role: str = "discord", timeout: float = 60) -> dict:
    """No model, provider or CUDA calls; probe the exact proposed mount view."""
    _owner(role)
    if role == "public":
        probe = """import errno,json,os
from pathlib import Path
from stockagent.live.service_code_release import PUBLIC_ENTRYPOINT, verify_mounted_source
root=Path.cwd()
receipt=Path(os.environ['STOCKAGENT_SERVICE_CODE_RELEASE'])
result=verify_mounted_source(receipt,root,os.getpid(),role='public')
try:
    (root/PUBLIC_ENTRYPOINT).open('ab').close()
except OSError as exc:
    assert exc.errno == errno.EROFS, str(exc)
else:
    raise RuntimeError('public code mount is not read-only')
print(json.dumps({'readonly_verified':True,'mounted_files':result['native_file_count']}))
"""
        result = run_in_namespace(receipt, root, ["-c", probe], timeout=timeout, mount_role=role)
        if result.returncode:
            detail = result.stderr[-2000:] or f"exit status {result.returncode}"
            raise RuntimeError(f"frozen public namespace verification failed: {detail}")
        return json.loads(result.stdout)
    probe = """import json,errno,os,hashlib,stat
from pathlib import Path
from stockagent.live.completed_inference_cache import implementation_identity,file_identity
from stockagent.live.service_code_release import verify_mounted_source
root=Path.cwd()
receipt=Path(os.environ['STOCKAGENT_SERVICE_CODE_RELEASE'])
proof=verify_mounted_source(receipt,root,os.getpid())
code=implementation_identity()
# This probe must work with the earlier, already sealed owner modules as well.
fd=os.open(receipt,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
try:
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        raise ValueError('invalid receipt file')
    os.set_blocking(fd,True)
    with os.fdopen(fd,'rb',closefd=False) as stream:
        raw=stream.read(8*1024**2+1)
finally:
    os.close(fd)
if len(raw)>8*1024**2 or hashlib.sha256(raw).hexdigest()!=proof['receipt_sha256']:
    raise RuntimeError('release receipt changed during namespace identity probe')
files=json.loads(raw)['code']['files']
for item in code:
    name=str(Path(item['path']).relative_to(root))
    if name not in files or name=='train.py':
        raise RuntimeError('inference dependency is not pinned: '+name)
try:
    (root/'stockagent/live/completed_inference_cache.py').open('ab').close()
except OSError as exc:
    assert exc.errno==errno.EROFS, str(exc)
else:
    raise RuntimeError('code mount is not read-only')
result={'code':code,'entrypoint':file_identity(root/'services/discord_bot/bot.py'),'readonly_verified':True}
"""
    if role == "engine":
        probe += "\nengine_files=" + repr(ENGINE_CODE_FILES) + "\n"
        probe += """from stockagent.live.service_code_release import _owner, ENGINE_CODE_FILES
if _owner('engine')[0]!='stockagent-tw-day-trade-simulation.service' or ENGINE_CODE_FILES!=engine_files:
    raise RuntimeError('source release does not implement the engine owner contract')
if any(name not in files for name in engine_files):
    raise RuntimeError('engine dependency is not pinned')
result['engine_code']=[file_identity(root/name) for name in engine_files]
"""
    probe += "\nprint(json.dumps(result))\n"
    result = run_in_namespace(receipt, root, ["-c", probe],timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"frozen namespace verification failed: {result.stderr[-3000:]}")
    return json.loads(result.stdout)


def run_cli_against_active_source(root: Path, script: Path, arguments: list[str]) -> int | None:
    """Native-owner verifiers must inspect that owner's source, not research."""
    receipt = configured_release(root)
    if receipt is None:
        return None
    if os.environ.get(ENVIRONMENT) == str(receipt):
        verify_mounted_source(receipt, root, os.getpid())
        return None
    result = run_in_namespace(receipt, root, [str(script), *arguments], timeout=600)
    print(result.stdout, end="", flush=True)
    print(result.stderr, end="", file=sys.stderr, flush=True)
    return result.returncode


def verify_mounted_source(receipt: Path, root: Path, python_pid: int, *, role: str = "discord") -> dict:
    """Verify actual code/live-input mounts without claiming Gateway readiness."""
    proof = verify_frozen_source(receipt, root)
    raw = _receipt_bytes(receipt)
    if hashlib.sha256(raw).hexdigest() != proof["receipt_sha256"]:
        raise RuntimeError("frozen source receipt changed before native readback")
    value = json.loads(raw)
    process = Path(f"/proc/{python_pid}")
    mounted_count = 0
    unmounted = []
    native_root = process / "root" / str(root).lstrip("/")
    frozen_root = receipt.parent / "source"
    for name, digest in value["code"]["files"].items():
        if role == "public" and not any(name.startswith(directory + "/") for directory in CODE_DIRS):
            unmounted.append(name)
            continue
        if name == FORMAL_HISTORY_ENTRYPOINT:
            # It is sealed and checksum-verified by verify_frozen_source, but
            # deliberately not file-bound at its mutable workspace pathname.
            # Formal inference executes its verified bytes through the pinned
            # launcher; the Gateway must never claim this is a native mount.
            continue
        # Keep /proc/pid/root magic resolution. Path.resolve() here would jump
        # back to the observer's mount namespace and silently read the workspace.
        native = native_root / name
        frozen = frozen_root / name
        a, b = native.stat(), frozen.stat()
        if ((a.st_dev, a.st_ino) != (b.st_dev, b.st_ino)
                or hashlib.sha256(runtime.read_regular_bytes(native, expected=a, maximum=2 * 1024**2)).hexdigest() != digest):
            raise ValueError(f"native owner is not bound to the frozen source: {name}")
        mounted_count += 1
    mounts = (process / "mountinfo").read_text().splitlines()
    for _source, target, readonly in mount_bindings(receipt, root, role=role):
        if not any(row.split()[4] == str(target) and ("ro" if readonly else "rw") in row.split()[5].split(",") for row in mounts):
            raise ValueError(f"native source/live-input mount has wrong access mode: {target}")
    for name, _, _ in (() if role == "public" else LIVE_INPUTS):
        source = Path("/proc/1/root") / str(root / SERVICE_DIR / name).lstrip("/")
        native = process / "root" / str(root / SERVICE_DIR / name).lstrip("/")
        a, b = source.stat(), native.stat()
        if (a.st_dev, a.st_ino) != (b.st_dev, b.st_ino):
            raise ValueError(f"native live input differs from the service manager's original view: {name}")
    return {**proof, "native_python_pid": python_pid, "readonly_mounts_verified": True,
            "native_file_count": mounted_count,
            "sealed_unmounted_entrypoints": (unmounted if role == "public" else [FORMAL_HISTORY_ENTRYPOINT]
                                             if FORMAL_HISTORY_ENTRYPOINT in value["code"]["files"] else []),
            "workspace_changes_not_auto_promoted": True}


def verify_owner_namespace(receipt: Path, root: Path, python_pid: int, *, role: str = "discord") -> dict:
    """Independent native-owner readback; no re-dating a service snapshot."""
    unit = _owner(role)[0]
    groups = Path(f"/proc/{python_pid}/cgroup").read_text().splitlines()
    if not any(unit in row.split(":", 2)[-1].split("/") for row in groups):
        label = {"discord": "Discord", "engine": "day-trade engine", "public": "public gateway"}[role]
        raise ValueError(f"namespace readback is not the native {label} process")
    return (verify_mounted_source(receipt, root, python_pid, role=role) if role == "public"
            else verify_mounted_source(receipt, root, python_pid))


def native_owner_pid(root: Path, *, role: str) -> int:
    """Find the unique Python owner in its allowlisted native service cgroup.

    MainPID can name the existing shell supervisor, not its Python child. Do
    not validate that supervisor's different mount/code view as the executor.
    """
    unit = _owner(role)[0]
    entrypoint = {"discord": ENTRYPOINT, "engine": ENGINE_CODE_FILES[0], "public": PUBLIC_ENTRYPOINT}[role]
    raw = (Path("/sys/fs/cgroup/system.slice") / unit / "cgroup.procs").read_text()
    tokens = raw.split()
    if len(raw) > 64 * 1024 or not 0 < len(tokens) <= 256 or not all(t.isdecimal() for t in tokens):
        raise ValueError("invalid native owner process inventory")
    matches = []
    for token in tokens:
        process = Path("/proc") / token
        try:
            command = process.joinpath("cmdline").read_bytes()
            if len(command) > 64 * 1024:
                raise ValueError("unbounded native owner command")
            arguments = command.rstrip(b"\0").split(b"\0")
            absolute = os.fsencode(root / entrypoint) in arguments
            relative = os.fsencode(entrypoint) in arguments and process.joinpath("cwd").readlink() == root
            if (absolute or relative) and process.joinpath("exe").readlink().name.startswith("python"):
                matches.append(int(token))
        except (FileNotFoundError, ProcessLookupError):
            continue  # A disappearing owner is not a valid acceptance candidate.
    if len(matches) != 1:
        raise ValueError("native service requires exactly one Python entrypoint owner")
    return matches[0]


def verify_startup_namespace(root: Path, *, role: str = "discord") -> dict:
    """Verify every cold start before the bot admits any resident model/code."""
    receipt = os.environ.get(ENVIRONMENT)
    if not receipt:
        raise ValueError("pinned source startup requires an explicit release receipt")
    return verify_owner_namespace(Path(receipt), root, os.getpid(), role=role)
