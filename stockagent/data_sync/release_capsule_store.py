"""Offline Linux store for explicitly pinned SACZIP01 releases.

Use distinct, pre-provisioned private directories on filesystems supporting
O_TMPFILE, atomic linkat and directory fsync. Blobs come first, immutable
receipts last. There is no mutable head. A crash may leave an unreferenced
blob, which a retry verifies and reuses. Never collect it here.

The caller retains the trusted pin separately, supplies the owner metadata
and checks it with the original release verifier before using restored code.
A checksum found on the storage medium is not an authorization to restore.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import stat
import struct

from .release_capsule import iter_capsule

_HEADER = struct.Struct("<8sQQ32s32s")
_MAGIC = b"SACPIN01"
_MAX_METADATA = 256 * 1024
_MAX_BLOB = 160 * 1024**2
_MAX_ZIP = 512 * 1024**2


def _check(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _digest(value: str) -> None:
    _check(
        type(value) is str and re.fullmatch("[0-9a-f]{64}", value) is not None,
        "invalid trusted SHA-256",
    )


@dataclass(frozen=True, slots=True)
class CapsulePin:
    """Bind an accepted original ZIP to an independently accepted receipt."""

    raw_sha256: str
    receipt_sha256: str

    def __post_init__(self) -> None:
        _digest(self.raw_sha256)
        _digest(self.receipt_sha256)


def make_receipt(
    encoded: bytes, *, raw_sha256: str, raw_bytes: int, metadata: bytes
) -> bytes:
    """Frame the owner's opaque restore controls. Installation verifies the codec."""
    _digest(raw_sha256)
    _check(
        type(encoded) is bytes
        and 0 < len(encoded) <= _MAX_BLOB
        and type(raw_bytes) is int
        and 0 < raw_bytes <= _MAX_ZIP
        and type(metadata) is bytes
        and 0 < len(metadata) <= _MAX_METADATA,
        "invalid capsule identity or controls",
    )
    return (
        _HEADER.pack(
            _MAGIC,
            raw_bytes,
            len(encoded),
            bytes.fromhex(raw_sha256),
            hashlib.sha256(encoded).digest(),
        )
        + metadata
    )


@dataclass(frozen=True, slots=True)
class _Receipt:
    blob: str
    size: int
    raw: str
    raw_size: int
    metadata: bytes

    def replay(self, encoded: bytes) -> Iterator[memoryview]:
        _check(
            type(encoded) is bytes and len(encoded) == self.size, "wrong blob length"
        )
        return iter_capsule(
            encoded,
            encoded_sha256=self.blob,
            raw_sha256=self.raw,
            raw_bytes=self.raw_size,
        )


def _parse(body: bytes, pin: CapsulePin) -> _Receipt:
    _check(
        type(body) is bytes
        and _HEADER.size < len(body) <= _HEADER.size + _MAX_METADATA
        and _sha(body) == pin.receipt_sha256,
        "wrong capsule receipt",
    )
    magic, raw_size, size, raw, blob = _HEADER.unpack_from(body)
    _check(
        magic == _MAGIC
        and raw.hex() == pin.raw_sha256
        and 0 < raw_size <= _MAX_ZIP
        and 0 < size <= _MAX_BLOB,
        "wrong original or receipt format",
    )
    return _Receipt(blob.hex(), size, raw.hex(), raw_size, body[_HEADER.size :])


def _binding(root: Path, fd: int) -> None:
    held = os.fstat(fd)
    _check(
        root.resolve(strict=True) == root
        and os.path.samestat(held, root.lstat())
        and held.st_uid == os.geteuid()
        and stat.S_IMODE(held.st_mode) == 0o700,
        "private directory binding changed",
    )


@contextmanager
def _directories(*roots: Path) -> Iterator[tuple[int, ...]]:
    with ExitStack() as stack:
        handles = []
        seen = set()
        for root in roots:
            _check(
                root.is_absolute()
                and root.resolve(strict=True) == root
                and not any(
                    root.is_relative_to(other) or other.is_relative_to(root)
                    for other in roots[: len(handles)]
                ),
                "use separate canonical directories",
            )
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            stack.callback(os.close, fd)
            _binding(root, fd)
            held = os.fstat(fd)
            key = held.st_dev, held.st_ino
            _check(key not in seen, "aliased storage roots")
            seen.add(key)
            handles.append(fd)
        yield tuple(handles)
        for root, fd in zip(roots, handles, strict=True):
            _binding(root, fd)


def _signature(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_ctime_ns,
        info.st_mtime_ns,
        info.st_mode,
        info.st_nlink,
        info.st_uid,
    )


@dataclass(frozen=True, slots=True)
class _Entry:
    directory: int
    name: str
    generation: tuple[int, ...]

    def check(self) -> None:
        named = os.stat(self.name, dir_fd=self.directory, follow_symlinks=False)
        _check(_signature(named) == self.generation, "capsule entry changed")


def _read(
    directory: int, name: str, limit: int, *, digest_only: bool = False
) -> tuple[bytes, _Entry]:
    named = os.stat(name, dir_fd=directory, follow_symlinks=False)
    _check(stat.S_ISREG(named.st_mode), "invalid capsule file type")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        _check(
            _signature(named) == _signature(info)
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1
            and stat.S_IMODE(info.st_mode) == 0o400
            and 0 < info.st_size <= limit,
            "unexpected capsule file",
        )
        if digest_only:
            result = hashlib.file_digest(stream, "sha256").digest()
        else:
            result = stream.read(info.st_size + 1)
            _check(len(result) == info.st_size, "short or growing capsule file")
        entry = _Entry(directory, name, _signature(info))
        _check(
            entry.generation == _signature(os.fstat(fd)),
            "capsule file changed while reading",
        )
        entry.check()
        return result, entry


def _put(
    directory: int,
    name: str,
    blocks: Iterable[bytes | memoryview],
    size: int,
    digest: str,
    dependencies: tuple[_Entry, ...] = (),
) -> _Entry:
    """Fsync and read back before a single no-replace publication per file."""
    expected = bytes.fromhex(digest)

    def verified() -> _Entry | None:
        try:
            actual, entry = _read(directory, name, size, digest_only=True)
        except FileNotFoundError:
            return None
        _check(actual == expected, "existing file conflicts with pin")
        return entry

    existing = verified()
    if existing is None:
        fd = os.open(".", os.O_TMPFILE | os.O_RDWR, 0o600, dir_fd=directory)
        with os.fdopen(fd, "w+b") as temp:
            written = 0
            for chunk in blocks:
                written += temp.write(chunk)
            _check(written == size, "short capsule write")
            temp.flush()
            os.fchmod(fd, 0o400)
            os.fsync(fd)
            temp.seek(0)
            _check(
                hashlib.file_digest(temp, "sha256").digest() == expected,
                "anonymous readback mismatch",
            )
            for dependency in dependencies:
                dependency.check()
            try:
                # Using dst_dir_fd requests linkat with AT_SYMLINK_FOLLOW on
                # the kernel-owned descriptor path. No named partial exists.
                os.link(
                    f"/proc/self/fd/{fd}",
                    name,
                    dst_dir_fd=directory,
                    follow_symlinks=True,
                )
            except FileExistsError:
                pass  # Another installer won. Its bytes must match too.
    os.fsync(directory)
    result = existing or verified()
    if result is None:
        raise ValueError("published capsule file disappeared")
    for dependency in dependencies:
        dependency.check()
    result.check()
    return result


@dataclass(frozen=True, slots=True)
class CapsuleStore:
    objects: Path
    receipts: Path

    def install(self, encoded: bytes, receipt: bytes, *, pin: CapsulePin) -> None:
        """Install or reuse this exact generation. Never replace a prior name."""
        _check(type(pin) is CapsulePin, "expected a trusted CapsulePin")
        control = _parse(receipt, pin)
        # The codec verifies the full ZIP before returning its iterator.
        control.replay(encoded)
        with _directories(self.objects, self.receipts) as (objects, receipts):
            blob = _put(
                objects, control.blob + ".sac", (encoded,), control.size, control.blob
            )
            _binding(self.objects, objects)
            _binding(self.receipts, receipts)
            _put(
                receipts,
                pin.receipt_sha256 + ".pin",
                (receipt,),
                len(receipt),
                pin.receipt_sha256,
                (blob,),
            )

    @staticmethod
    def _open(
        objects: int, receipts: int, pin: CapsulePin
    ) -> tuple[_Receipt, Iterator[memoryview], tuple[_Entry, ...]]:
        _check(type(pin) is CapsulePin, "expected a trusted CapsulePin")
        _digest(pin.receipt_sha256)
        body, receipt = _read(
            receipts, pin.receipt_sha256 + ".pin", _HEADER.size + _MAX_METADATA
        )
        control = _parse(body, pin)
        data, blob = _read(objects, control.blob + ".sac", control.size)
        blocks = control.replay(data)
        receipt.check()
        blob.check()
        return control, blocks, (receipt, blob)

    def verify(self, *, pin: CapsulePin) -> bytes:
        """Recover verified owner metadata for rebuilding a disposable index."""
        with _directories(self.objects, self.receipts) as (objects, receipts):
            control, _, _entries = self._open(objects, receipts, pin)
            return control.metadata

    def restore(self, destination: Path, *, pin: CapsulePin) -> tuple[Path, bytes]:
        """Verify then recover <raw_sha256>.zip and the exact owner controls."""
        with _directories(self.objects, self.receipts, destination) as (
            objects,
            receipts,
            output,
        ):
            control, blocks, entries = self._open(objects, receipts, pin)
            name = control.raw + ".zip"
            _put(output, name, blocks, control.raw_size, control.raw, entries)
            return destination / name, control.metadata
