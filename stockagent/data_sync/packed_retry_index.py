"""Optional bounded index for sealed-pack retry hints, local to one publication.

Pass BinarySealedPackHints in place of SealedPackHints only for an offline
trial. The original journal, source hash checks, capacity policy, and published
format are unchanged. The 110-byte SQLite payload retains both complete
digests and binds the primary key to the record. Its checksum detects damage,
not a trusted source generation. Never use this scratch database for resume.
"""

from hashlib import sha256
from hmac import compare_digest
import re
from struct import Struct

from stockagent.data_sync.packed_metadata import MetadataRows
from stockagent.data_sync.packing_checkpoint import SealedPackHints

_MAGIC = b"SRH\x01"
_BODY = Struct(">4sQH32s32s")
RECORD_BYTES = _BODY.size + sha256().digest_size
_SHA = re.compile("[0-9a-f]{64}")
_KEYS = frozenset({"kind", "path", "size", "mode", "sha256", "storage"})
_STORAGE = frozenset({"kind", "member", "object_sha256"})
_MAX_SIZE = (1 << 63) - 1  # same nonnegative SQLite INTEGER domain


class InvalidRetryIndex(RuntimeError):
    """Abort this disposable index. Do not swallow a partial insertion as a bad donor."""


def _path_ok(path):
    return (
        type(path) is str
        and "\x00" not in path
        and all(part not in ("", ".", "..") for part in path.split("/"))
    )


def _checked(row):
    if (
        type(row) is not dict
        or row.keys() != _KEYS
        or row["kind"] != "file"
        or not _path_ok(row["path"])
    ):
        raise InvalidRetryIndex("invalid retry member")
    if (
        type(row["size"]) is not int
        or not 0 <= row["size"] <= _MAX_SIZE
        or type(row["mode"]) is not int
        or not 0 <= row["mode"] <= 0o7777
    ):
        raise InvalidRetryIndex("invalid retry size or mode")
    pack = row["storage"]
    if (
        type(pack) is not dict
        or pack.keys() != _STORAGE
        or pack["kind"] != "pack"
        or type(pack["member"]) is not str
        or pack["member"] != row["path"]
    ):
        raise InvalidRetryIndex("invalid retry pack member")
    for value in (row["sha256"], pack["object_sha256"]):
        if type(value) is not str or not _SHA.fullmatch(value):
            raise InvalidRetryIndex("invalid retry digest")
    return row


class _RetryRows(MetadataRows[dict]):
    """Private SQL adapter. The existing TEXT-affinity data column accepts bound bytes as BLOB."""

    def __init__(self, volatile_index_bytes):
        # The base class uses encode even before spill for duplicate path resolution.
        super().__init__(_checked, _checked, volatile_index_bytes=volatile_index_bytes)

    def _record(self, value, bucket=None):
        if bucket is not None:
            raise InvalidRetryIndex("retry hints have no mutable bucket")
        row = _checked(value)
        key = self._key(row["path"])
        body = _BODY.pack(
            _MAGIC,
            row["size"],
            row["mode"],
            bytes.fromhex(row["sha256"]),
            bytes.fromhex(row["storage"]["object_sha256"]),
        )
        # Fixed-width body followed by the exact BLOB primary key is unambiguous.
        return key, "file", row["size"], None, None, body + sha256(body + key).digest()

    def _decode_record(self, key, payload):
        if (
            type(key) is not bytes
            or type(payload) is not bytes
            or len(payload) != RECORD_BYTES
        ):
            raise InvalidRetryIndex("invalid retry envelope")
        body = payload[: _BODY.size]
        if not compare_digest(sha256(body + key).digest(), payload[_BODY.size :]):
            raise InvalidRetryIndex("retry checksum or primary key changed")
        magic, size, mode, digest, pack = _BODY.unpack(body)
        if magic != _MAGIC or size > _MAX_SIZE or mode > 0o7777:
            raise InvalidRetryIndex("unsupported retry layout or value")
        try:
            path = key.decode("utf-8", errors="surrogatepass")
        except UnicodeDecodeError as exc:
            raise InvalidRetryIndex("invalid retry path encoding") from exc
        if not _path_ok(path):
            raise InvalidRetryIndex("invalid retry path")
        return {
            "kind": "file",
            "size": size,
            "mode": mode,
            "sha256": digest.hex(),
            "path": path,
            "storage": {"kind": "pack", "member": path, "object_sha256": pack.hex()},
        }


class BinaryRetryIndex:
    """Only the disposable retry_files surface is exposed. No export, restoration or reopen."""

    def __init__(self, volatile_index_bytes):
        self._rows = _RetryRows(volatile_index_bytes)

    def __enter__(self):
        self._rows.__enter__()
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        if self._rows is not None:
            self._rows.close()
            self._rows = None

    @property
    def spilled(self):
        return self._rows.spilled

    def __len__(self):
        return len(self._rows)

    def upsert(self, row):
        self._rows.upsert(row)

    def take_file_hint(self, path):
        return self._rows.take_file_hint(path)

    def ordered_file_hints(self):
        # Seals are loaded by receipt hash. Only SQLite orders their union by member path.
        if not self.spilled:
            raise InvalidRetryIndex("ordered retry hints require a spilled index")
        return self._rows.ordered_file_hints()


class BinarySealedPackHints(SealedPackHints):
    """Instantiate explicitly in place of SealedPackHints to opt into one local retry index."""

    @staticmethod
    def member_index(volatile_index_bytes):
        return BinaryRetryIndex(volatile_index_bytes)
