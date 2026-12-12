"""Receipt/file integrity, separate from completeness and PIT eligibility."""
from __future__ import annotations

from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import time

import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_bytes, durable_replace, sha256_file


VERIFICATION_CACHE_CONTRACT = 1
MAX_VERIFICATION_CACHE_BYTES = 8 * 1024**2
MAX_VERIFICATION_CACHE_ENTRIES = 20_000


def read_verification_cache(path: Path) -> dict:
    """Optional local acceleration evidence, never a substitute for receipts."""
    try:
        if path.is_symlink():
            return {}
        with path.open('rb') as stream:
            raw = stream.read(MAX_VERIFICATION_CACHE_BYTES + 1)
        if len(raw) > MAX_VERIFICATION_CACHE_BYTES:
            return {}
        payload = json.loads(raw)
        if (isinstance(payload, dict) and payload.get('contract_version') == VERIFICATION_CACHE_CONTRACT
                and isinstance(payload.get('files'), dict)):
            return payload['files']
    except (OSError, ValueError):
        pass
    return {}


def write_verification_cache(path: Path, cache: dict) -> bool:
    """Only background producers persist memoized checks; readers stay read-only.

    Atomic concurrent writers may discard another process's cache additions,
    causing a recheck, never accepting a different file or receipt. Bound the
    cache to today's proofs; source observations/receipts are never rewritten.
    """
    if path.is_symlink():
        return False
    epoch = int(time.time() // 86400)
    prefix = f'{{"contract_version":{VERIFICATION_CACHE_CONTRACT},"files":{{'.encode()
    suffix = b"}}\n"
    remaining = MAX_VERIFICATION_CACHE_BYTES - len(prefix) - len(suffix)
    entries = []
    # Prefer newer cache entries when old immutable generations take up
    # space. Each retained entry remains a complete receipt/member proof.
    for key, value in reversed(cache.items()):
        binding = value.get('binding') if isinstance(value, dict) else value
        if not isinstance(binding, list) or len(binding) != 11 or binding[-1] != epoch:
            continue
        name = json.dumps(key, ensure_ascii=False).encode()
        proof = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
        entry = name + b":" + proof
        used = len(entry) + bool(entries)
        if used > remaining:
            continue
        entries.append(entry)
        remaining -= used
        if len(entries) >= MAX_VERIFICATION_CACHE_ENTRIES:
            break
    payload = prefix + b",".join(reversed(entries)) + suffix
    try:
        try:
            if path.stat().st_size == len(payload):
                with path.open("rb") as stream:
                    if stream.read(len(payload) + 1) == payload:
                        return True
        except FileNotFoundError:
            pass
        _replace_verification_cache(path, payload)
    except OSError:
        return False  # Optional cache failure must not fail a valid acquisition.
    return True


def _replace_verification_cache(path: Path, payload: bytes) -> None:
    """Bound crash residue to one staging file, even when the writer is killed."""
    if os.name != 'posix':
        atomic_write_bytes(path, payload, durable=True, mode=0o600)
        return
    import fcntl

    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    lock_path = path.with_name(f'.{path.name}.writer.lock')
    stage = path.with_name(f'.{path.name}.pending')

    def private_stream(target):
        descriptor = os.open(target, flags, 0o600)
        info = os.fstat(descriptor)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid()
                or info.st_mode & 0o077):
            os.close(descriptor)
            raise OSError('Verification cache staging requires a private regular file')
        return os.fdopen(descriptor, 'r+b')

    with private_stream(lock_path) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with private_stream(stage) as handle:
            # A preceding interrupted write belongs to this same optional
            # cache. The published cache remains readable until the rename.
            handle.truncate(0)
            handle.write(payload)
        durable_replace(stage, path)


def signature(path: Path) -> tuple[int, ...]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _partition_memo_matches(source, entry, binding):
    """A head-only memo can never witness immutable part generations."""
    from stockagent.data.partitioned_parquet import _manifest_location, MAX_MEMBERS, MAX_MANIFEST_BYTES
    if not isinstance(entry, dict) or entry.get('contract') != 'partition_receipt_members_v1' or entry.get('binding') != binding:
        return False
    members = entry.get('members')
    if not isinstance(members, list) or len(members) > MAX_MEMBERS:
        return False
    base, name, _ = _manifest_location(source.resolve())
    namespace = base / name
    # The cached vector must cover the actual complete manifest, even if the
    # optional cache itself was truncated/corrupted into otherwise valid JSON.
    with source.open('rb') as stream:
        raw = stream.read(MAX_MANIFEST_BYTES + 1)
    if len(raw) > MAX_MANIFEST_BYTES or hashlib.sha256(raw).hexdigest() != binding[-2]:
        return False
    manifest = json.loads(raw)
    if not isinstance(manifest, dict):
        return False
    declared = manifest.get('members')
    if not isinstance(declared, list) or len(declared) != len(members):
        return False
    proofs = []
    for item, declared_part in zip(members, declared, strict=True):
        if (not isinstance(item, list) or len(item) != 2 or not isinstance(item[0], str)
                or not isinstance(item[1], list) or len(item[1]) != 5):
            return False
        member = Path(item[0])
        if (member.parent != namespace or not re.fullmatch(r'p_[a-f0-9]{64}_[a-f0-9]{32}\.parquet', member.name)
                or not isinstance(declared_part, dict) or base / str(declared_part.get('path')) != member
                or member.is_symlink() or list(signature(member)) != item[1]):
            return False
        proofs.append((member, item[1]))
    # Two full metadata passes fence the complete member set. No footer decode
    # or hash is repeated while the receipt AND every inode/ctime stay fixed.
    return all(list(signature(path)) == expected for path, expected in proofs)


@lru_cache(maxsize=8192)
def _checked(path: str, before: tuple[int, ...], rows: int, size: int,
             digest: str, verify_hash: bool, verification_epoch: int = 0) -> str | None:
    source = Path(path)
    if before[2] < 12:
        return "empty_or_truncated_parquet"
    if before[2] != size:
        return "parquet_size_mismatch"
    try:
        footer = pq.ParquetFile(source)
        if footer.metadata.num_rows != rows:
            return "parquet_row_mismatch"
        if verify_hash and sha256_file(source) != digest:
            return "parquet_hash_mismatch"
        if signature(source) != before:
            return "file_changed_during_check"
    except (OSError, ValueError):
        return "unreadable_parquet"
    return None


def parquet_receipt_error(root: Path, receipt: dict, *, verify_hash: bool = True,
                          verification_cache: dict | None = None) -> str | None:
    """Return a reason on failure; warm checks are keyed by inode/ctime/mtime.

    The footer proves rows, not economic meaning. Legitimate nulls and measured
    zeros are never replaced. A caller must separately verify receipt identity.
    """
    relative = receipt.get("parquet_path")
    if not isinstance(relative, str) or not relative:
        return "missing_parquet_reference"
    part = Path(relative)
    if part.is_absolute() or ".." in part.parts:
        return "unsafe_parquet_path"
    source = root / part
    if source.is_symlink() or not source.resolve().is_relative_to(root.resolve()):
        return "unsafe_parquet_path"
    rows, size, digest = (receipt.get(key) for key in ("rows", "parquet_size_bytes", "sha256"))
    if (type(rows) is not int or rows < 0 or type(size) is not int or size < 12
            or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None):
        return "invalid_parquet_receipt"
    try:
        before = signature(source)
    except FileNotFoundError:
        return "missing_parquet"
    except OSError:
        return "unreadable_parquet"
    resolved = str(source.resolve())
    from stockagent.data.partitioned_parquet import is_partition_manifest, ParquetSource
    if is_partition_manifest(source):
        # Cache only the complete verified member inventory, never the head
        # inode alone. Like the legacy memo, force a full SHA check daily.
        memo = verification_cache if verify_hash and isinstance(verification_cache, dict) else None
        epoch = int(time.time() // 86400)
        binding = [VERIFICATION_CACHE_CONTRACT, resolved, *before, rows, size, digest, epoch]
        try:
            if memo is not None and _partition_memo_matches(source, memo.get(resolved), binding):
                return None if signature(source) == before else 'file_changed_during_check'
            if before[2] != size or sha256_file(source) != digest:
                return 'parquet_hash_mismatch'
            snapshot = ParquetSource(source)
            if snapshot.rows != rows:
                return 'parquet_row_mismatch'
            snapshot.verify()
            if signature(source) != before:
                return 'file_changed_during_check'
            if memo is not None:
                memo[resolved] = {'contract': 'partition_receipt_members_v1', 'binding': binding,
                                 'members': [[str(path), list(signature(path))] for path in snapshot.members]}
            return None
        except (OSError, ValueError):
            if memo is not None:
                memo.pop(resolved, None)
            return 'unreadable_parquet'
    # A positive memo binds the full receipt, file identity and mutation clocks.
    # Recheck at least daily even when filesystem metadata did not change.
    # Footer-only validation must never populate a SHA-256 verification memo.
    memo = verification_cache if verify_hash and isinstance(verification_cache, dict) else None
    epoch = int(time.time() // 86400) if memo is not None else 0
    binding = [VERIFICATION_CACHE_CONTRACT, resolved, *before, rows, size, digest, epoch]
    if memo is not None and memo.get(resolved) == binding:
        try:
            return None if signature(source) == before else 'file_changed_during_check'
        except OSError:
            return 'unreadable_parquet'
    result = _checked(resolved, before, rows, size, digest, verify_hash, epoch)
    if memo is not None:
        if result is None:
            memo[resolved] = binding
        else:
            memo.pop(resolved, None)
    return result
