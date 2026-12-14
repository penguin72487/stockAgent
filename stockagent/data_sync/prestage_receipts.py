"""Offline v1 completed-run prestage receipts and static status-path guards.

An ingress owner must hold its exclusive lease and pin the mount namespace,
workspace, policy, paths and expected generation throughout. Recheck lifecycle,
source SHA and local staged SHA before seal, including reuse. These helpers do
not acquire that lease, authenticate data, publish cold bytes or issue an ACK.
Linux /proc, O_TMPFILE, hard links and file/directory fsync are required.
"""

from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat

from stockagent.data_sync.desync_snapshots import SnapshotError, _canonical_json_bytes

__all__ = ["check_paths", "receipt_session"]


def _prestage_json(raw: bytes, expected: dict) -> dict:
    """Match v1 types and proof, without depending on whitespace or key order."""
    from datetime import datetime

    def unique(pairs):
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("duplicate receipt key")
        return value

    try:
        previous = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
        recorded = previous["recorded_at"]
        sha = previous["content_sha256_proof"]["sha256"]
        if not (
            re.fullmatch(
                r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?(?:Z|\+00:00)",
                recorded,
            )
            and re.fullmatch(r"[0-9a-f]{64}", sha)
        ):
            raise ValueError()
        datetime.fromisoformat(recorded)
        observed = expected["source_observation"]
        proof = {
            "files": observed["files"],
            "logical_bytes": observed["logical_bytes"],
            "sha256": sha,
        }
        wanted = {**expected, "recorded_at": recorded, "content_sha256_proof": proof}
        if _canonical_json_bytes(previous) != _canonical_json_bytes(wanted):
            raise ValueError()
        return previous
    except (KeyError, TypeError, ValueError, RecursionError):
        raise SnapshotError("invalid existing E prestage receipt") from None


def _receipt_stamp(s):
    return (
        s.st_dev,
        s.st_ino,
        s.st_uid,
        s.st_gid,
        s.st_mode,
        s.st_nlink,
        s.st_size,
        s.st_mtime_ns,
        s.st_ctime_ns,
    )


@contextmanager
def _receipt_slot(path: Path, *, final_stamp=None):
    """Hold the state and journal directories across transfer and verification."""
    from contextlib import ExitStack
    from stockagent.data_sync.immutable_replication import open_readonly_no_symlinks

    directory = path.absolute().parent
    state = directory.parent
    if ".." in state.parts or directory.name != "ingress-prestage-receipts":
        raise SnapshotError("unsafe E prestage receipt root")
    with ExitStack() as stack:
        # Allow the original mkdir(parents=True) behavior, without following links.
        root = state.parent
        while not root.exists() and root.parent != root:
            root = root.parent
        base = open_readonly_no_symlinks(root)
        stack.callback(os.close, base)
        if not stat.S_ISDIR(os.fstat(base).st_mode):
            raise SnapshotError("invalid E prestage receipt ancestor")
        # A retry can start below a previously unsynced mkdir. Pin the same
        # complete chain through the same-device root on every attempt.
        chain = [(root, base)]
        boundary = root
        while boundary != boundary.parent:
            here = chain[-1][1]
            above = os.stat("..", dir_fd=here, follow_symlinks=False)
            if above.st_dev != os.fstat(here).st_dev:
                break
            top = os.open(
                "..", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=here
            )
            stack.callback(os.close, top)
            if not os.path.samestat(above, os.fstat(top)):
                raise SnapshotError("E prestage ancestor changed")
            boundary = boundary.parent
            chain.append((boundary, top))
        parents = [base]
        middle = []
        for part in directory.relative_to(root).parts:
            if parents[-1] != base:
                current = os.fstat(parents[-1])
                if current.st_uid != os.geteuid() or current.st_mode & 0o022:
                    raise SnapshotError("unsafe E prestage receipt parent")
            try:
                os.mkdir(part, 0o700, dir_fd=parents[-1])
            except FileExistsError:
                pass
            fd = os.open(
                part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parents[-1]
            )
            stack.callback(os.close, fd)
            parents.append(fd)
            middle.append(((middle[-1][0] if middle else root) / part, fd))
        folder = parents[-1]

        def check():
            for p, fd in chain + middle:
                if (
                    not os.path.samestat(p.lstat(), os.fstat(fd))
                    or p.resolve(strict=True) != p
                ):
                    raise SnapshotError("E prestage ancestor replaced")
            for p, fd in ((state, parents[-2]), (directory, folder)):
                s = os.fstat(fd)
                if (
                    not stat.S_ISDIR(s.st_mode)
                    or s.st_uid != os.geteuid()
                    or s.st_mode & 0o022
                    or p.resolve(strict=True) != p
                    or not os.path.samestat(s, p.lstat())
                ):
                    raise SnapshotError("E prestage receipt directory changed")

        def sync():
            check()
            for fd in reversed(parents):
                os.fsync(fd)
            for _, fd in chain[1:]:
                os.fsync(fd)
            check()

        check()
        yield folder, check, sync
        check()
        if final_stamp is not None:
            try:
                named = os.stat(path.name, dir_fd=folder, follow_symlinks=False)
            except FileNotFoundError:
                raise SnapshotError(
                    "E prestage receipt identity lost at close"
                ) from None
            if _receipt_stamp(named) != final_stamp():
                raise SnapshotError("E prestage receipt identity changed at close")


def _observe_receipt(slot, name, expected, *, seal=None):
    folder, check, sync = slot

    def named():
        return os.stat(name, dir_fd=folder, follow_symlinks=False)

    check()
    try:
        first = named()
    except FileNotFoundError:
        if seal is not None:
            raise SnapshotError("E prestage receipt disappeared") from None
        return None
    if (
        not stat.S_ISREG(first.st_mode)
        or first.st_uid != os.geteuid()
        or first.st_nlink != 1
        or stat.S_IMODE(first.st_mode) not in (0o600, 0o644)
        or not 0 < first.st_size <= 65536
    ):
        raise SnapshotError("unexpected existing E prestage receipt")
    stamp = _receipt_stamp(first)
    if seal is not None and stamp != seal[1]:
        raise SnapshotError("E prestage receipt replaced during transfer")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    try:

        def verify():
            check()
            if not (_receipt_stamp(os.fstat(fd)) == stamp == _receipt_stamp(named())):
                raise SnapshotError("E prestage receipt identity changed")

        verify()
        raw = os.pread(fd, first.st_size + 1, 0)
        if len(raw) != first.st_size:
            raise SnapshotError("short or growing E prestage receipt")
        verify()
        row = _prestage_json(raw, expected)
        if seal is not None:
            if row != seal[0]:
                raise SnapshotError("E prestage receipt differs during transfer")
            os.fsync(fd)
            sync()
            verify()
        return row, stamp
    finally:
        os.close(fd)


def _seal_receipt(slot, name, expected, row, prior):
    """Same Linux FD publication pattern as release_capsule_store._put, v1 modes."""
    folder, check, _ = slot
    check()
    if prior is None:
        raw = _canonical_json_bytes(row)
        if not 0 < len(raw) <= 65536:
            raise SnapshotError("invalid E prestage receipt size")
        _prestage_json(raw, expected)
        fd = os.open(".", os.O_TMPFILE | os.O_RDWR, 0o600, dir_fd=folder)
        with os.fdopen(fd, "w+b") as out:
            if out.write(raw) != len(raw):
                raise SnapshotError("short E prestage receipt write")
            out.flush()
            os.fchmod(fd, 0o644)
            os.fsync(fd)
            if os.pread(fd, len(raw) + 1, 0) != raw or os.fstat(fd).st_nlink:
                raise SnapshotError("E prestage temporary receipt differs")
            check()
            # Linux linkat, using the still-open anonymous file. No named partial.
            os.link(
                f"/proc/self/fd/{fd}", name, dst_dir_fd=folder, follow_symlinks=True
            )
            prior = (row, _receipt_stamp(os.fstat(fd)))
    if _observe_receipt(slot, name, expected, seal=prior) != prior:
        raise SnapshotError("E prestage receipt changed during transfer")
    return prior[1]


def _prestage_alias(path: Path, protected: Path) -> bool:
    """Compare physical ancestors and lexical suffixes across static bind aliases."""

    def lineage(leaf):
        for parent in (leaf, *leaf.parents):
            try:
                info = parent.stat()
            except FileNotFoundError:
                continue
            yield (info.st_dev, info.st_ino), leaf.relative_to(parent)

    ancestors = list(lineage(protected))
    return any(
        seen == fixed and suffix.is_relative_to(tail)
        for seen, suffix in lineage(path)
        for fixed, tail in ancestors
    )


def _prestage_mount_id(handle: int) -> int:
    with open(f"/proc/self/fdinfo/{handle}", "rb") as info:
        for line in info:
            if line.startswith(b"mnt_id:"):
                return int(line.split()[1])
    raise ValueError("unknown status mount")


def _prestage_mount_path(raw: bytes) -> Path:
    # One pass: a literal backslash followed by digits must stay literal.
    decoded = re.sub(rb"\\([0-7]{3})", lambda m: bytes([int(m[1], 8)]), raw)
    path = Path(os.fsdecode(decoded))
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("invalid mount location")
    return path


def _prestage_bound_status(status: Path, protected: tuple[Path, ...]) -> bool:
    """Project the write through other visible names of this filesystem."""
    for parent in status.parents:
        try:
            fd = os.open(parent, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            continue
        try:
            mount_id = _prestage_mount_id(fd)
            dev = os.fstat(fd).st_dev
        finally:
            os.close(fd)
        break
    else:
        raise ValueError("unknown status parent")
    device = f"{os.major(dev)}:{os.minor(dev)}".encode()
    location = None
    views = []
    with open("/proc/self/mountinfo", "rb") as mounts:
        for line in mounts:
            number, _, source, raw_root, raw_point, _ = line.split(b" ", 5)
            if source != device:
                continue
            point = _prestage_mount_path(raw_point)
            if int(number) == mount_id:
                location = _prestage_mount_path(raw_root) / status.relative_to(point)
            elif any(
                point.is_relative_to(p) or p.is_relative_to(point) for p in protected
            ):
                views.append((_prestage_mount_path(raw_root), point))
    if location is None:
        raise ValueError("unknown status filesystem")
    for root, point in views:
        if location.is_relative_to(root):
            alternate = point / location.relative_to(root)
            if any(alternate.is_relative_to(p) for p in protected) and _prestage_alias(
                status, alternate
            ):
                return True
    return False


def _prestage_status_file(path: Path) -> bool:
    """Reject aliases of individual files before any status read or replace."""
    try:
        fd = os.open(path, os.O_PATH | os.O_NOFOLLOW)
    except FileNotFoundError:
        return True

    try:
        current = os.fstat(fd)
        if not stat.S_ISREG(current.st_mode) or current.st_nlink != 1:
            return False
        parent = os.open(path.parent, os.O_PATH | os.O_NOFOLLOW | os.O_DIRECTORY)
        try:
            return _prestage_mount_id(fd) == _prestage_mount_id(
                parent
            ) and os.path.samestat(current, path.lstat())
        finally:
            os.close(parent)
    finally:
        os.close(fd)


def check_paths(
    *,
    stage_root: Path,
    state_root: Path,
    output: Path | None,
    protected_inputs: tuple[Path, ...],
) -> None:
    """Call before status reads and writes, including progress and failures."""
    try:
        stage = stage_root.resolve()
        receipts = (state_root / "ingress-prestage-receipts").resolve()
        if _prestage_alias(receipts, stage) or _prestage_alias(stage, receipts):
            raise ValueError()
        if output is not None:
            status = output.resolve()
            if (
                output.is_symlink()
                or _prestage_alias(status, stage)
                or _prestage_alias(status, receipts)
                or not _prestage_status_file(status)
                or _prestage_bound_status(status, (stage, receipts))
                or any(
                    _prestage_alias(status, source.resolve())
                    for source in protected_inputs
                )
            ):
                raise ValueError()
    except (OSError, RuntimeError, ValueError):
        raise SnapshotError(
            "ambiguous E prestage status or receipt destination"
        ) from None


def _bound_expected(path: Path, expected: dict) -> dict:
    """Reconstruct the owner's v1 fields. Freshness and enrollment are external."""
    from stockagent.data_sync.artifact_maintenance import automatic_dataset_name
    from stockagent.data_sync.training_return import admitted

    try:
        expected = json.loads(_canonical_json_bytes(expected))
        relative = expected["relative_root"]
        if not (
            isinstance(relative, str)
            and "\x00" not in relative
            and Path(relative).as_posix() == relative
            and admitted(relative, {"scopes": ("markets", "ablations")})
        ):
            raise ValueError()
        observed = expected["source_observation"]
        if not (
            isinstance(observed, dict)
            and set(observed)
            == {
                "files",
                "logical_bytes",
                "portable_fingerprint_sha256",
                "newest_mtime_ns",
            }
            and all(
                type(observed[key]) is int and observed[key] >= minimum
                for key, minimum in (
                    ("files", 1),
                    ("logical_bytes", 0),
                    ("newest_mtime_ns", 1),
                )
            )
            and re.fullmatch(r"[0-9a-f]{64}", observed["portable_fingerprint_sha256"])
        ):
            raise ValueError()

        # The owner's _prestage_on_e hashes default JSON separators and escaping.
        identity = {
            "root": relative,
            "files": observed["files"],
            "bytes": observed["logical_bytes"],
            "portable": observed["portable_fingerprint_sha256"],
            "newest_mtime_ns": observed["newest_mtime_ns"],
        }
        generation = sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        dataset = automatic_dataset_name(relative)
        stage = Path(expected["staged_artifact_root"])
        node = stage.parent.parent.name
        if not (
            path.name == f"{dataset}-{generation}.json"
            and stage.anchor == "/"
            and ".." not in stage.parts
            and "\x00" not in str(stage)
            and re.fullmatch(r"[A-Za-z0-9_.-]+", node)
            and node.strip("-.") == node
            and stage.parts[-5:]
            == (generation, "ingress-staging", node, dataset, "artifacts")
        ):
            raise ValueError()
        bound = {
            "schema_version": 1,
            "contract": "completed_training_e_prestage_v1",
            "state": "staged_not_cold_published",
            "relative_root": relative,
            "dataset": dataset,
            "source_generation": generation,
            "staged_artifact_root": str(stage),
            "staged_source": str(stage / relative),
            "source_observation": observed,
            "cold_published": False,
            "source_retired": False,
            "simulation_promotion": False,
        }
        if _canonical_json_bytes(expected) != _canonical_json_bytes(bound):
            raise ValueError()
        return bound
    except (KeyError, TypeError, ValueError, RecursionError, SnapshotError):
        raise SnapshotError("invalid E prestage binding") from None


@contextmanager
def receipt_session(path: Path, expected: dict):
    """Yield (previous or None, seal) for one trusted, owner-built v1 request.

    The supplied path must already be inside the trusted state root. Supply the
    fixed v1 fields without recorded_at or content_sha256_proof in expected.
    On normal exit exactly one seal(row) must have succeeded. Do not report
    success before the context has also exited. A failed sync may leave a
    complete visible file. Recheck both endpoints and retry via a new session.
    """
    expected = _bound_expected(path, expected)
    sealed = None
    with _receipt_slot(path, final_stamp=lambda: sealed) as slot:
        prior = _observe_receipt(slot, path.name, expected)
        previous = (
            json.loads(_canonical_json_bytes(prior[0])) if prior is not None else None
        )
        active = True

        def seal(row):
            nonlocal active, sealed
            if not active:
                raise SnapshotError("inactive E prestage receipt session")
            active = False
            if prior is not None and _canonical_json_bytes(
                row
            ) != _canonical_json_bytes(prior[0]):
                raise SnapshotError("E prestage receipt changed during reuse")
            sealed = _seal_receipt(slot, path.name, expected, row, prior)

        try:
            yield previous, seal
            if sealed is None:
                raise SnapshotError("unsealed E prestage receipt")
        finally:
            active = False
