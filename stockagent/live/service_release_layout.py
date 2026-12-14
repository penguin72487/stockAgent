"""Lossless, optional timestamp sidecar for a retained service source ZIP.

Trust the receipt SHA and sidecar SHA independently. This Linux-only helper
requires the original receipt, original ZIP and the same numeric uid/gid.
The ZIP carries file modes. The pinned inventory and namespace determine
every other path, including empty live-input mount points. No live input is
copied. Unsupported metadata is refused instead of being silently stripped.

Only a new offline source tree can be created. Keep the original UI, owner
receipts and service admission checks. This is neither a standalone backup
nor a deployment or permission to remove an existing source directory.
"""

from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import stat
import struct
import tempfile
import zipfile
import zlib

from stockagent.data_sync.desync_snapshots import rename_without_overwrite
from stockagent.live import service_code_release as owner
from stockagent.runtime_identity import identity_sha256

_HEADER = struct.Struct("<8s32s32sII")
_CLOCK = struct.Struct("<qq")
_MAGIC = b"SALAY001"
_MIB = 1024**2
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NOATIME


def _check(value: bool, message: str) -> None:
    if not value:
        raise ValueError(message)


def _sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def _member(name: str) -> None:
    path = PurePosixPath(name)
    parts = path.parts
    _check(
        bool(parts)
        and not path.is_absolute()
        and str(path) == name
        and len(parts) <= 32
        and "\\" not in name
        and "\0" not in name
        and not name.endswith((".pyc", ".pyo"))
        and all(not p.startswith(".") and p != "__pycache__" for p in parts)
        and (
            (parts[0] in owner.CODE_DIRS and len(parts) >= 2)
            or (
                path.parent == PurePosixPath(owner.SERVICE_DIR) and name.endswith(".py")
            )
            or name == owner.FORMAL_HISTORY_ENTRYPOINT
        ),
        "invalid frozen service member",
    )


@dataclass(frozen=True, slots=True)
class _ZipBody:
    """Read a bounded member from its private ZIP and verify it on every use."""

    archive: zipfile.ZipFile
    entry: zipfile.ZipInfo
    digest: str

    def __len__(self) -> int:
        return self.entry.file_size

    def read(self) -> bytes:
        try:
            body = self.archive.read(self.entry)
        except (zipfile.BadZipFile, NotImplementedError, zlib.error, EOFError) as exc:
            raise ValueError("corrupt source ZIP") from exc
        _check(
            len(body) == len(self) and _sha(body) == self.digest,
            "ZIP member checksum mismatch",
        )
        return body


@dataclass(frozen=True, slots=True)
class _Node:
    body: bytes | _ZipBody | None
    mode: int


def _matches(stream, body: bytes | _ZipBody) -> bool:
    expected = body.read() if isinstance(body, _ZipBody) else body
    if len(expected) < _MIB:
        return stream.read(len(expected) + 1) == expected
    # A retained source.zip can reach 160 MiB. Compare every byte and EOF
    # without allocating a second copy of the whole file on readback.
    with memoryview(expected) as view:
        for start in range(0, len(view), _MIB):
            chunk = view[start : start + _MIB]
            if stream.read(len(chunk)) != chunk:
                return False
    return not stream.read(1)


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    _check(len(result) == len(pairs), "duplicate service receipt field")
    return result


def _inventory(
    receipt: bytes, bundle: bytes, expected: str, *, lifetime: ExitStack | None = None
) -> dict[str, _Node]:
    _check(
        type(receipt) is bytes
        and 0 < len(receipt) <= 8 * _MIB
        and type(expected) is str
        and _sha(receipt) == expected,
        "receipt checksum mismatch",
    )
    doc = json.loads(receipt.decode("utf-8"), object_pairs_hook=_unique_fields)
    _check(
        isinstance(doc, dict)
        and doc.get("state") == "built"
        and type(doc.get("schema_version")) is int
        and doc.get("schema_version") == 1
        and isinstance(doc.get("service_namespace"), dict)
        and isinstance(doc.get("code"), dict)
        and isinstance(doc.get("source_bundle"), dict),
        "invalid service receipt",
    )
    namespace = doc["service_namespace"]
    root = namespace.get("workspace_root")
    _check(
        isinstance(root, str)
        and Path(root).is_absolute()
        and identity_sha256(namespace)
        == identity_sha256(owner.namespace_contract(Path(root))),
        "incompatible service namespace",
    )
    release = doc["source_bundle"]
    files = doc["code"].get("files")
    _check(
        isinstance(files, dict)
        and owner.ENTRYPOINT in files
        and len(files) <= 8192
        and release.get("files") == files
        and identity_sha256(files) == doc["code"].get("source_sha256")
        and release.get("file") == "source.zip"
        and type(bundle) is bytes
        and 0 < len(bundle) <= 160 * _MIB
        and _sha(bundle) == release.get("sha256"),
        "release inventory or bundle mismatch",
    )
    nodes = {}
    try:
        with ExitStack() as local:
            stack = local if lifetime is None else lifetime
            archive = stack.enter_context(zipfile.ZipFile(io.BytesIO(bundle)))
            entries = archive.infolist()
            _check(
                len(entries) == len(files)
                and {e.filename for e in entries} == files.keys()
                and sum(e.file_size for e in entries) <= 128 * _MIB,
                "invalid ZIP membership or size",
            )
            for entry in entries:
                name = entry.filename
                _member(name)
                st = entry.external_attr >> 16
                mode = stat.S_IMODE(st)
                _check(
                    entry.orig_filename == name
                    and entry.file_size <= 2 * _MIB
                    and entry.create_system == 3
                    and stat.S_ISREG(st)
                    and mode in (0o444, 0o555)
                    and not entry.flag_bits & 1
                    and entry.compress_type
                    in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED),
                    "invalid ZIP member",
                )
                member = _ZipBody(archive, entry, files[name])
                # The default is a fully materialized, verified layout. Capsule
                # callers hold a private archive open for one version only.
                # Preflight verifies every member before any write. Readback
                # verifies it while comparing bytes, before any owner checks.
                body = member.read() if lifetime is None else member
                nodes[name] = _Node(body, mode)
    except (zipfile.BadZipFile, NotImplementedError, zlib.error, EOFError) as exc:
        raise ValueError("corrupt source ZIP") from exc
    directory = _Node(None, 0o555)
    for child, kind, _ in owner.LIVE_INPUTS:
        name = f"{owner.SERVICE_DIR}/{child}"
        _check(name not in nodes, "unexpected live input")
        nodes[name] = directory if kind == "directory" else _Node(b"", 0o444)
    for name in list(nodes):
        for parent in PurePosixPath(name).parents:
            _check(
                nodes.setdefault(str(parent), directory) == directory,
                "file is also a directory",
            )
    _check(len(nodes) - len(files) <= 512, "excessive directory count")
    return dict(sorted(nodes.items()))


def _header(nodes: dict[str, _Node], receipt_sha256: str) -> bytes:
    # Bind the order and interpretation of every timestamp pair. A modified
    # placeholder contract or recipe cannot silently shift dates onto other files.
    shape = [[n, x.mode, x.body is None] for n, x in nodes.items()]
    return _HEADER.pack(
        _MAGIC,
        bytes.fromhex(receipt_sha256),
        bytes.fromhex(identity_sha256(shape)),
        os.geteuid(),
        os.getegid(),
    )


def _identity(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_ctime_ns,
        info.st_atime_ns,
        info.st_mtime_ns,
        info.st_size,
        info.st_nlink,
        info.st_mode,
    )


@contextmanager
def _directories(
    root: Path, nodes: dict[str, _Node], *, create: bool
) -> Iterator[dict[str, int]]:
    """Walk only known children via their open, no-follow directory descriptors."""
    _check(
        root.is_absolute() and root.resolve(strict=True) == root,
        "use a canonical source directory",
    )
    with ExitStack() as held:
        handles = {}
        for name, node in nodes.items():
            if node.body is not None:
                continue
            path = PurePosixPath(name)
            if name == ".":
                fd = os.open(root, _DIRECTORY)
            else:
                parent = handles[str(path.parent)]
                if create:
                    os.mkdir(path.name, 0o700, dir_fd=parent)
                fd = os.open(path.name, _DIRECTORY, dir_fd=parent)
            held.callback(os.close, fd)
            handles[name] = fd
        yield handles
        for name, fd in handles.items():
            _check(
                os.path.samestat((root / name).lstat(), os.fstat(fd)),
                "directory binding changed",
            )


def _timestamps(root: Path, nodes: dict[str, _Node]) -> bytes:
    children = {name: set() for name, node in nodes.items() if node.body is None}
    links = dict.fromkeys(children, 2)
    for name, node in nodes.items():
        if name != ".":
            path = PurePosixPath(name)
            parent = str(path.parent)
            children[parent].add(path.name)
            if node.body is None:
                links[parent] += 1
    stamps = bytearray()
    with _directories(root, nodes, create=False) as dirs:
        before = {name: _identity(os.fstat(fd)) for name, fd in dirs.items()}
        for name, sub in children.items():
            _check(
                set(os.listdir(dirs[name])) == sub, "unexpected directory membership"
            )
        generations = {}
        for name, node in nodes.items():
            path = PurePosixPath(name)
            if node.body is None:
                fd = dirs[name]
            else:
                parent = dirs[str(path.parent)]
                info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
                _check(
                    stat.S_ISREG(info.st_mode)
                    and info.st_size == len(node.body)
                    and info.st_nlink == 1,
                    "unexpected source type or length",
                )
                fd = os.open(
                    path.name,
                    os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOATIME,
                    dir_fd=parent,
                )
            try:
                st = os.fstat(fd)
                _check(
                    (st.st_uid, st.st_gid) == (os.geteuid(), os.getegid())
                    and st.st_nlink == links.get(name, 1)
                    and stat.S_IMODE(st.st_mode) == node.mode
                    and not os.listxattr(fd),
                    "unsupported source metadata",
                )
                if node.body is not None:
                    _check(_identity(st) == _identity(info), "source binding changed")
                    with os.fdopen(fd, "rb", closefd=False) as stream:
                        _check(_matches(stream, node.body), "source bytes differ")
                else:
                    _check(
                        before[name] == _identity(st),
                        "directory changed during inventory",
                    )
                stamps.extend(_CLOCK.pack(st.st_atime_ns, st.st_mtime_ns))
                generations[name] = _identity(st)
            finally:
                if node.body is not None:
                    os.close(fd)
        for name, generation in generations.items():
            _check(
                _identity((root / name).lstat()) == generation,
                "source changed during verification",
            )
    return bytes(stamps)


def capture_layout(
    source: Path, receipt: bytes, bundle: bytes, *, receipt_sha256: str
) -> bytes:
    """Verify a sealed source tree against its exact ZIP and return a sidecar."""
    nodes = _inventory(receipt, bundle, receipt_sha256)
    return _header(nodes, receipt_sha256) + zlib.compress(
        _timestamps(source, nodes), level=9
    )


def _seal(fd: int, mode: int, clocks: tuple[int, int]) -> None:
    os.fchmod(fd, mode)
    os.utime(fd, ns=clocks)
    os.fsync(fd)


def _write(root: Path, nodes: dict[str, _Node], stamps: bytes, workers: int) -> None:
    clocks = dict(zip(nodes, _CLOCK.iter_unpack(stamps), strict=True))
    with _directories(root, nodes, create=True) as dirs:

        def write(name: str) -> None:
            node = nodes[name]
            if node.body is None:
                return
            path = PurePosixPath(name)
            fd = os.open(
                path.name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=dirs[str(path.parent)],
            )
            with os.fdopen(fd, "wb") as stream:
                body = node.body
                stream.write(body.read() if isinstance(body, _ZipBody) else body)
                stream.flush()
                _seal(fd, node.mode, clocks[name])

        if workers == 1:
            for name in nodes:
                write(name)
        else:
            # Only writes to distinct new files can overlap. Preserve the
            # per-file durability barrier and bound the pending work queue.
            names = list(nodes)
            with ThreadPoolExecutor(
                max_workers=workers, thread_name_prefix="layout"
            ) as pool:
                for start in range(0, len(names), 64):
                    for _ in pool.map(write, names[start : start + 64]):
                        pass
        for name in reversed(dirs):
            _seal(dirs[name], nodes[name].mode, clocks[name])


def restore_layout(
    destination: Path,
    receipt: bytes,
    bundle: bytes,
    layout: bytes,
    *,
    receipt_sha256: str,
    layout_sha256: str,
    workers: int = 1,
) -> Path:
    """Recover only source/ in new private scratch, after full byte/attribute checks.

    Use exclusive scratch, never a service root. A crash or late I/O error
    may leave an unaccepted staging directory or source/. Preserve that
    directory for inspection and retry in fresh scratch.
    """
    _check(type(workers) is int and 1 <= workers <= 8, "invalid layout writer count")
    _check(
        type(layout) is bytes
        and _HEADER.size < len(layout) <= _MIB
        and type(layout_sha256) is str
        and _sha(layout) == layout_sha256,
        "layout checksum mismatch",
    )
    nodes = _inventory(receipt, bundle, receipt_sha256)
    _check(
        layout[: _HEADER.size] == _header(nodes, receipt_sha256),
        "layout identity mismatch",
    )
    limit = len(nodes) * _CLOCK.size
    stream = zlib.decompressobj()
    try:
        stamps = stream.decompress(layout[_HEADER.size :], limit + 1)
    except zlib.error as exc:
        raise ValueError("invalid timestamp stream") from exc
    _check(
        len(stamps) == limit
        and stream.eof
        and not stream.unused_data
        and not stream.unconsumed_tail,
        "invalid timestamp stream boundary",
    )
    _check(
        destination.is_absolute() and destination.resolve(strict=True) == destination,
        "use canonical scratch",
    )
    fd = os.open(destination, _DIRECTORY)
    try:
        held = os.fstat(fd)

        def private_scratch() -> bool:
            st = destination.lstat()
            return (
                os.path.samestat(held, st)
                and st.st_uid == os.geteuid()
                and stat.S_IMODE(st.st_mode) == 0o700
            )

        _check(
            private_scratch() and not os.listdir(fd),
            "scratch must be empty and private",
        )
        parent = Path(f"/proc/self/fd/{fd}")
        target = destination / "source"
        with tempfile.TemporaryDirectory(dir=parent, prefix=".stage-") as tmp:
            stage = Path(tmp).resolve(strict=True)
            _check(
                stage.parent == destination and private_scratch(),
                "scratch moved",
            )
            # Keep the sealed 0555 directory in this same parent. Moving
            # across parents would require permission to change its '..'.
            _write(stage, nodes, stamps, workers)
            _check(_timestamps(stage, nodes) == stamps, "source timestamps differ")
            verified = stage.lstat()
            _check(
                private_scratch() and os.listdir(fd) == [stage.name],
                "destination binding changed",
            )
            rename_without_overwrite(parent / stage.name, parent / "source")
        os.fsync(fd)
        _check(
            private_scratch()
            and os.listdir(fd) == ["source"]
            and os.path.samestat(verified, target.lstat()),
            "published source binding changed",
        )
        _check(_timestamps(target, nodes) == stamps, "published timestamps differ")
        _check(private_scratch(), "published scratch binding changed")
        return target
    finally:
        os.close(fd)
