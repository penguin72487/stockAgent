"""Immutable, lossless paper-journal byte views with explicit append lineage.

Reader-first representation only: there is deliberately no environment switch
or automatic production enrollment. The existing executor owns transactions,
the original JSONL projection, financial semantics and post-fsync commit/ACK.
Unknown mutations require a complete new epoch, never an inferred append.
"""
from __future__ import annotations

from bisect import bisect_right
from contextlib import contextmanager
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import time
import uuid

from downloader.artifact_io import atomic_write_json
from stockagent.live.paper_mode_snapshot import _put_object, _read_object, _generation


CONTRACT = "paper_immutable_journal_lineage_v1"
FILENAMES = ("signals.jsonl", "orders.jsonl", "fills.jsonl", "events.jsonl", "marks.jsonl", "benchmark_marks.jsonl")
DIRECTORY = "journal_objects"
HEADS = "journal_heads"
CHUNK_BYTES = 4 * 1024**2
MAX_HEAD_BYTES = 2 * 1024**2
MAX_ENCODED_CHUNK_BYTES = CHUNK_BYTES + 128 * 1024
MAX_SOURCE_BYTES = 1024**4
MAX_NODES = 100_000
MAX_CHUNKS = 1_000_000
# A seed/replace can name tens of thousands of 4 MiB chunks. Keep each
# manifest below MAX_HEAD_BYTES using the existing parent-linked node format.
_SNAPSHOT_CHUNKS_PER_NODE = 4_096
APPEND_INTENT_CONTRACT = "paper_journal_expected_append_v1"
MAX_APPEND_BYTES = 256 * 1024**2
SPARSE_JOURNAL = "signals.jsonl"
_POINTER_KEYS = {"contract", "journal", "head", "source_generation"}


class PaperJournalProjectionChanged(OSError):
    """A reader has to reacquire its committed journal generation."""


def _head_path(path: Path) -> Path:
    if path.name not in FILENAMES:
        raise ValueError("unsupported paper journal")
    return path.parent / HEADS / (path.name + ".json")


def managed(path: Path) -> bool:
    path = Path(path)
    if path.name not in FILENAMES:
        return False
    head = _head_path(path)
    for control in (head, head.with_suffix(".enrolled"), _intent_path(path)):
        try:
            control.lstat()
        except FileNotFoundError:
            continue
        return True
    return False


def _intent_path(path: Path) -> Path:
    return _head_path(path).with_suffix(".append-intent.json")


def _reseal_intent_path(path: Path) -> Path:
    return _head_path(path).with_suffix(".reseal-intent.json")


def layout_generations(root: Path, *, names=FILENAMES) -> dict:
    result = {}
    for name in names:
        if name not in FILENAMES:
            raise ValueError("unsupported paper journal")
        path = _head_path(Path(root) / name)
        for member in (path, path.with_suffix(".enrolled")):
            try:
                value = member.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(value.st_mode):
                raise ValueError("journal layout requires regular control files")
            result[str(member.relative_to(root))] = list(_generation(value))
        source = Path(root) / name
        if managed(source):
            # A financial commit may not acknowledge a raw projection that
            # is ahead of its immutable head after an interrupted write.
            pointer = _pointer(source)
            if tuple(pointer["source_generation"]) != _generation(source.lstat()):
                raise PaperJournalProjectionChanged("paper journal projection is ahead of its accepted head")
            if list(_generation(path.lstat())) != result[str(path.relative_to(root))]:
                raise PaperJournalProjectionChanged("paper journal head changed during commit capture")
    return result


@contextmanager
def _objects(root: Path):
    descriptor = os.open(root / DIRECTORY, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        yield descriptor
    finally:
        os.close(descriptor)


def _reference(value, *, maximum=MAX_HEAD_BYTES):
    return (isinstance(value, dict) and set(value) == {"sha256", "size_bytes"}
            and isinstance(value["sha256"], str) and len(value["sha256"]) == 64
            and all(c in "0123456789abcdef" for c in value["sha256"])
            and type(value["size_bytes"]) is int and 0 < value["size_bytes"] <= maximum)


def _valid_pointer(payload, name: str) -> bool:
    if (not isinstance(payload, dict) or set(payload) not in (_POINTER_KEYS, _POINTER_KEYS | {"sealed_prefix_bytes"})
            or payload["contract"] != CONTRACT or payload["journal"] != name
            or not _reference(payload["head"]) or not isinstance(payload["source_generation"], list)
            or len(payload["source_generation"]) != 5 or any(type(x) is not int for x in payload["source_generation"])):
        return False
    if "sealed_prefix_bytes" not in payload:
        return True
    sealed = payload["sealed_prefix_bytes"]
    return name == SPARSE_JOURNAL and type(sealed) is int and 0 < sealed <= payload["source_generation"][2]


def _pointer(path):
    pointer = _head_path(path)
    descriptor = os.open(pointer, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(descriptor, "rb") as handle:
        before = os.fstat(handle.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size > MAX_HEAD_BYTES:
            raise ValueError("invalid journal head pointer")
        payload = json.loads(handle.read(MAX_HEAD_BYTES + 1))
        if _generation(before) != _generation(os.fstat(handle.fileno())) or _generation(before) != _generation(pointer.lstat()):
            raise PaperJournalProjectionChanged("journal head changed during read")
    if not _valid_pointer(payload, path.name):
        raise ValueError("invalid journal head contract")
    return payload


def head_for_source_generation(path: Path, generation: tuple[int, ...]) -> str | None:
    """Identify the representation of an already accepted source generation.

    This only fences cache identity; it does not verify bytes or authorize
    adopting a new head. Callers read the journal to prove new ancestry.
    """
    path = Path(path)
    if not managed(path):
        return None
    pointer = _pointer(path)
    if tuple(pointer["source_generation"]) != generation or _generation(path.lstat()) != generation:
        raise PaperJournalProjectionChanged("journal head does not cover the observed source generation")
    return pointer["head"]["sha256"]


def sealed_projection_bytes(path: Path) -> int:
    """Observe which raw bytes are absent in an accepted projection."""
    path = Path(path)
    if path.name != SPARSE_JOURNAL or not managed(path):
        return 0
    pointer = _pointer(path)
    if tuple(pointer["source_generation"]) != _generation(path.lstat()):
        raise PaperJournalProjectionChanged("journal projection changed outside accepted lineage")
    return pointer.get("sealed_prefix_bytes", 0)


def _read_node(directory, reference):
    if not _reference(reference):
        raise ValueError("invalid journal node reference")
    node = json.loads(_read_object(directory, reference, cache=True))
    if (not isinstance(node, dict) or set(node) != {"contract", "operation", "epoch", "parent", "base_size", "size_bytes", "chunks"}
            or node["contract"] != CONTRACT or node["operation"] not in {"seed", "append", "replace"}
            or not isinstance(node["epoch"], str) or len(node["epoch"]) != 32
            or any(c not in "0123456789abcdef" for c in node["epoch"])
            or type(node["base_size"]) is not int or type(node["size_bytes"]) is not int
            or not 0 <= node["base_size"] <= node["size_bytes"] <= MAX_SOURCE_BYTES
            or not isinstance(node["chunks"], list) or len(node["chunks"]) > MAX_CHUNKS
            or (node["parent"] is not None and not _reference(node["parent"]))):
        raise ValueError("invalid immutable journal node")
    size = node["base_size"]
    for item in node["chunks"]:
        if (not isinstance(item, dict) or set(item) != {"sha256", "size_bytes", "raw_sha256", "raw_size_bytes"}
                or not _reference({k: item[k] for k in ("sha256", "size_bytes")}, maximum=MAX_ENCODED_CHUNK_BYTES)
                or type(item["raw_size_bytes"]) is not int or not 0 < item["raw_size_bytes"] <= CHUNK_BYTES
                or not isinstance(item["raw_sha256"], str) or len(item["raw_sha256"]) != 64
                or any(c not in "0123456789abcdef" for c in item["raw_sha256"])):
            raise ValueError("invalid immutable journal chunk")
        size += item["raw_size_bytes"]
    if size != node["size_bytes"] or (node["operation"] != "append" and node["base_size"] != 0):
        raise ValueError("journal node byte coverage mismatch")
    return node


class JournalSnapshot:
    """One content-bound byte partition; replaces never extend an old epoch."""
    def __init__(self, path: Path, *, minimum_offset: int = 0, _captured_pointer=None):
        if type(minimum_offset) is not int or not 0 <= minimum_offset <= MAX_SOURCE_BYTES:
            raise ValueError("invalid immutable journal range")
        self.path = Path(path)
        self.pointer = _pointer(self.path) if _captured_pointer is None else _captured_pointer
        self.head = self.pointer["head"]
        self.generation = tuple(self.pointer["source_generation"])
        self.sealed_prefix_bytes = self.pointer.get("sealed_prefix_bytes", 0)
        if minimum_offset > self.generation[2]:
            raise ValueError("immutable journal range starts past its source")
        self.chunks, self.ancestors, self.starts = [], {}, []
        with _objects(self.path.parent) as directory:
            reference, chain, seen = self.head, [], set()
            for _ in range(MAX_NODES):
                if reference["sha256"] in seen:
                    raise ValueError("journal lineage cycle")
                seen.add(reference["sha256"])
                node = _read_node(directory, reference)
                self.ancestors[reference["sha256"]] = node["size_bytes"]
                chain.append(node)
                if node["operation"] != "append":
                    break
                if node["parent"] is None:
                    raise ValueError("append journal has no accepted parent")
                if minimum_offset > 0 and node["base_size"] <= minimum_offset:
                    break  # Only this explicitly requested range is verified.
                reference = node["parent"]
            else:
                raise ValueError("journal lineage exceeds bounded depth")
            self.epoch = chain[0]["epoch"]
            self.covered_start = chain[-1]["base_size"]
            size = self.covered_start
            for node in reversed(chain):
                if node["epoch"] != self.epoch or node["base_size"] != size:
                    raise ValueError("journal append parent/epoch mismatch")
                self.chunks.extend(node["chunks"])
                size = node["size_bytes"]
                if len(self.chunks) > MAX_CHUNKS:
                    raise ValueError("journal chunk inventory exceeds bounds")
        self.size = size
        cursor = self.covered_start
        for chunk in self.chunks:
            self.starts.append(cursor)
            cursor += chunk["raw_size_bytes"]
        if self.size != self.generation[2]:
            raise ValueError("journal projection size does not match immutable view")

    def extends(self, head: str | None, size: int) -> bool:
        return head is not None and self.ancestors.get(head) == size

    def read_chunk(self, index):
        item = self.chunks[index]
        with _objects(self.path.parent) as directory:
            return _decode_chunk(directory, item)


def audit_append_only_prefix(path: Path, previous: dict | None = None) -> dict:
    """Hash the pinned logical byte prefix while its owner may append.

    Intended for a read-only service cutover that leaves the ledger writer
    running. Unlike exact-generation streaming readers, this permits proven
    append descendants only; a replacement, unaccepted tail or changed
    immutable object still rejects admission. No lock is held while hashing.
    """
    path = Path(path)

    def captured_pointer():
        deadline = time.monotonic() + 2.0
        while True:
            try:
                pointer = _pointer(path)
                current = path.lstat()
                if not stat.S_ISREG(current.st_mode) or _generation(current) != tuple(pointer["source_generation"]):
                    raise OSError(f"paper journal head has not accepted the current projection: {path.name}")
                return pointer
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.025)

    def require_descendant(snapshot, proof):
        original_file = tuple(proof["source_generation"][:2])
        if (snapshot.epoch != proof["epoch"] or snapshot.generation[:2] != original_file
                or not snapshot.extends(proof["head_sha256"], proof["size_bytes"])):
            raise OSError("paper journal does not retain the accepted append-only prefix")

    # Capture the small head and physical generation together BEFORE walking
    # its immutable tree. A legitimate append during that walk is expected.
    original = JournalSnapshot(path, _captured_pointer=captured_pointer())
    size = original.size if previous is None else previous["size_bytes"]
    if previous is not None:
        require_descendant(original, previous)
    proof = previous or {"size_bytes": size, "head_sha256": original.head["sha256"],
                         "epoch": original.epoch, "source_generation": list(original.generation)}
    digest = hashlib.sha256()
    for index, start in enumerate(original.starts):
        if start >= size:
            break
        raw = original.read_chunk(index)
        digest.update(raw[:size - start])
    current = JournalSnapshot(path, minimum_offset=max(0, size - 1), _captured_pointer=captured_pointer())
    require_descendant(current, proof)
    value = digest.hexdigest()
    if previous is not None and value != previous["sha256"]:
        raise OSError("paper journal prefix bytes differ from the previous accepted head")
    return {**proof, "sha256": value, "verified_prefix_bytes": size,
            "current_size_bytes": current.size, "immutable_append_prefix_verified": True}


def _check_raw_projection(path, fd, chunks, *, sealed_prefix_bytes=0, observe=None,
                          observe_stored=None, start_offset=0):
    """Decode the specified authority range; compare its physically retained bytes.

    A thin projection is NOT a byte stream before its sealed offset. Never
    feed its holes to a CSV/Parquet/JSONL consumer or use them as ledger proof.
    The owner independently verifies the logical stream when creating a hole.
    """
    offset = start_offset
    with _objects(path.parent) as directory:
        for item in chunks:
            raw = _decode_chunk(directory, item)
            end = offset + len(raw)
            if end > sealed_prefix_bytes:
                start = max(offset, sealed_prefix_bytes)
                retained = raw[start - offset:]
                if os.pread(fd, end - start, start) != retained:
                    raise ValueError("raw journal tail differs from immutable history")
                if observe_stored is not None:
                    observe_stored(retained)
            if observe is not None:
                observe(raw)
            offset = end
    if offset != os.fstat(fd).st_size:
        raise ValueError("raw journal projection size differs from immutable history")


def _decode_chunk(directory, item):
    import pyarrow as pa
    reference = {key: item[key] for key in ("sha256", "size_bytes")}
    encoded = _read_object(directory, reference, cache=True, suffix=".zst")
    # The validated node bounds the native decoder's destination to <= 4 MiB.
    raw = pa.decompress(encoded, decompressed_size=item["raw_size_bytes"],
                        codec="zstd", asbytes=True)
    if len(raw) != item["raw_size_bytes"] or hashlib.sha256(raw).hexdigest() != item["raw_sha256"]:
        raise ValueError("journal raw chunk hash mismatch")
    return raw


class _JournalReader(io.RawIOBase):
    def __init__(self, snapshot):
        self.snapshot, self.cursor = snapshot, 0
        self.descriptor = os.open(snapshot.path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            self._check()
        except BaseException:
            os.close(self.descriptor)
            self.descriptor = -1
            raise
        self.cached_chunk = (-1, b"")

    def _check(self):
        if (not stat.S_ISREG(os.fstat(self.descriptor).st_mode)
                or _generation(os.fstat(self.descriptor)) != self.snapshot.generation
                or _generation(self.snapshot.path.lstat()) != self.snapshot.generation):
            raise PaperJournalProjectionChanged("paper journal projection changed outside accepted lineage")

    def fileno(self):
        # Metadata only unless verified_journal_projection has independently
        # proved every retained raw byte against the immutable representation.
        return self.descriptor

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.cursor

    def seek(self, offset, whence=io.SEEK_SET):
        self._checkClosed()
        if whence not in (io.SEEK_SET, io.SEEK_CUR, io.SEEK_END):
            raise ValueError("invalid journal seek origin")
        target = offset + (self.cursor if whence == io.SEEK_CUR else self.snapshot.size if whence == io.SEEK_END else 0)
        if target < 0:
            raise ValueError("negative journal seek")
        if target < self.snapshot.covered_start:
            raise ValueError("seek precedes verified immutable journal range")
        self.cursor = target
        return target

    def readinto(self, target):
        self._checkClosed()
        if self.cursor < self.snapshot.covered_start:
            raise ValueError("read precedes verified immutable journal range")
        count = min(len(target), max(0, self.snapshot.size - self.cursor))
        written = 0
        while written < count:
            index = bisect_right(self.snapshot.starts, self.cursor) - 1
            if self.cached_chunk[0] != index:
                # Immutable chunks, plus open/close fences, make per-8-KiB
                # projection stat polling redundant. Keep a boundary check
                # before each new chunk, not millions of extra syscalls.
                self._check()
                self.cached_chunk = (index, self.snapshot.read_chunk(index))
            chunk = self.cached_chunk[1]
            offset = self.cursor - self.snapshot.starts[index]
            length = min(count - written, len(chunk) - offset)
            target[written:written + length] = chunk[offset:offset + length]
            self.cursor += length
            written += length
        return written

    def close(self):
        if not self.closed:
            try:
                if self.descriptor >= 0:
                    self._check()
            finally:
                if self.descriptor >= 0:
                    os.close(self.descriptor)
                    self.descriptor = -1
                super().close()


def _record_uncaptured_read(path: Path):
    from stockagent.live import tw_day_trade_service_sync

    # Some native engine/Discord release bases predate request-local capture.
    # They have no captured read-set to invalidate. Keep the event mandatory
    # when the public gateway supplies the capture hook.
    record = getattr(tw_day_trade_service_sync, "record_uncaptured_journal_read", None)
    if record is not None:
        record(path)


def open_paper_journal(path: Path, mode="rb", *, encoding=None, **options):
    path = Path(path)
    _record_uncaptured_read(path)
    if not managed(path):
        return path.open(mode, encoding=encoding, **options)
    if mode not in {"r", "rb"}:
        raise ValueError("immutable journal writers must use canonical append/replacement owner")
    if set(options) - {"errors", "newline"} or (mode == "rb" and options):
        raise ValueError("unknown immutable journal reader options")
    if mode == "rb" and encoding is not None:
        raise ValueError("binary journal reader does not take an encoding")
    stream = io.BufferedReader(_JournalReader(JournalSnapshot(path)))
    return stream if mode == "rb" else io.TextIOWrapper(stream, encoding=encoding or "utf-8", **options)


def snapshot_of(stream):
    if isinstance(stream, io.TextIOWrapper):
        stream = stream.buffer
    raw = getattr(stream, "raw", None)
    return raw.snapshot if isinstance(raw, _JournalReader) else None


def open_paper_journal_range(path: Path, *, minimum_offset: int):
    """Canonical bounded reader, NOT a complete-history or retirement proof.

    Verify the head-to-range chain and every decoded selected chunk, retaining
    the original projection fences. The default full reader is unchanged.
    """
    path = Path(path)
    _record_uncaptured_read(path)
    if managed(path):
        stream = io.BufferedReader(_JournalReader(JournalSnapshot(path, minimum_offset=minimum_offset)))
    else:
        if type(minimum_offset) is not int or minimum_offset < 0:
            raise ValueError("invalid journal range")
        stream = path.open("rb")
    try:
        stream.seek(minimum_offset)
    except BaseException:
        stream.close()
        raise
    return stream


@contextmanager
def open_paper_journal_from_parent(path: Path, *, parent_head: str | None,
                                   parent_size: int, minimum_offset: int):
    """Open one verified delta read; fall back to the full oracle if replaced.

    The caller must already have an index, count or tail for this exact
    content-addressed parent. The bounded reader itself proves ancestry and
    stays open for consumption. Legacy sizes, matching inodes and mutable
    promotions alone cannot authorize an incremental read.
    """
    if not 0 <= minimum_offset <= parent_size:
        raise ValueError("journal parent read starts outside the retained prefix")
    if parent_head is not None and minimum_offset and managed(path):
        with open_paper_journal_range(path, minimum_offset=minimum_offset) as stream:
            snapshot = snapshot_of(stream)
            if snapshot is not None and snapshot.extends(parent_head, parent_size):
                yield stream
                return
    with open_paper_journal(path, "rb") as stream:
        yield stream


@contextmanager
def verified_journal_projection(path: Path):
    """Bounded compatibility bridge for file-only lazy/columnar readers.

    Materialize/collect inside this context. Enrolled inputs first prove EVERY
    retained projection byte against decoded immutable chunks, then expose the
    already-open inode through procfs. Open/close and head-generation fences
    reject concurrent changes. This deliberately costs a full validation pass;
    it is an operator/export bridge, not an opening-path latency shortcut or a
    RAM/disk copy of a multi-gigabyte journal. Legacy readers retain their path.
    """
    path = Path(path)
    if not managed(path):
        yield path
        return
    snapshot = JournalSnapshot(path)
    if snapshot.sealed_prefix_bytes:
        raise ValueError("sealed paper journal requires a streaming logical reader, not a file-only projection")
    with _JournalReader(snapshot) as reader:
        _check_raw_projection(path, reader.fileno(), snapshot.chunks)
        reader._check()
        descriptor_path = Path(f"/proc/self/fd/{reader.fileno()}")
        if not descriptor_path.exists():
            raise OSError("file-only journal readers require a live procfs descriptor")
        if _pointer(path) != snapshot.pointer:
            raise OSError("journal head changed during projection validation")
        yield descriptor_path
        reader._check()
        if _pointer(path) != snapshot.pointer:
            raise OSError("journal head changed during projection collection")


def rebind_cloned_journals(
    source_root: Path, target_root: Path, *,
    expected_stored_hashes: dict[str, tuple[int, str]] | None = None,
) -> dict:
    """Verify an explicit private clone before binding its new raw inodes.

    A directory copy changes raw file generations. Copying the old head or
    simply accepting matching sizes is NOT an append proof. Validate every
    retained target byte against the copied immutable chunk hashes first.
    If a caller captured a raw copy digest, compare it in that same readback,
    excluding the sparse prefix exactly as the private copier did.
    Callers retain their source/maintenance lease and may only promote after
    their ordinary complete-ledger checks and a new committed-view receipt.
    There is no enrollment, financial write, live repair or deletion here.
    """
    source_root, target_root = Path(source_root), Path(target_root)
    if source_root.resolve() == target_root.resolve():
        raise ValueError("journal clone requires a distinct private target")
    stored_hashes = expected_stored_hashes or {}
    if not stored_hashes.keys() <= set(FILENAMES):
        raise ValueError("unexpected journal in clone copy digest")
    plans = []
    for name in FILENAMES:
        source, target = source_root / name, target_root / name
        if not managed(source):
            if managed(target) or name in stored_hashes:
                raise ValueError("clone contains a journal layout absent from its source")
            continue
        original, cloned = JournalSnapshot(source), JournalSnapshot(target)
        if original.pointer != cloned.pointer:
            raise ValueError("clone does not retain the exact immutable journal head")
        # The original projection must still describe the accepted source;
        # reading a stale/corrupt head can never authorize a clone rebind.
        with _JournalReader(original):
            pass
        fd = os.open(target, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as stream:
            before = os.fstat(stream.fileno())
            generation = _generation(before)
            if not stat.S_ISREG(before.st_mode) or before.st_size != cloned.size:
                raise ValueError("clone projection is not the complete regular journal")
            copy_proof = stored_hashes.get(name)
            stored_digest = hashlib.sha256() if copy_proof is not None else None
            if copy_proof is not None and copy_proof[0] != cloned.sealed_prefix_bytes:
                raise ValueError("clone copy digest is for a different stored range")
            _check_raw_projection(target, stream.fileno(), cloned.chunks,
                                  sealed_prefix_bytes=cloned.sealed_prefix_bytes,
                                  observe_stored=stored_digest.update if stored_digest is not None else None)
            if stored_digest is not None and stored_digest.hexdigest() != copy_proof[1]:
                raise ValueError("clone stored journal differs from source copy digest")
            if (_generation(os.fstat(stream.fileno())) != generation
                    or _generation(target.lstat()) != generation):
                raise OSError("clone projection changed during complete readback")
        if _generation(source.lstat()) != original.generation or _pointer(source) != original.pointer:
            raise OSError("original journal changed during clone validation")
        plans.append((source, target, original, generation))
    result = {}
    # Do not change any pointer until all journals passed independent full
    # readback. A partial/failed clone is never a promotable financial commit.
    for source, target, original, generation in plans:
        if (_generation(source.lstat()) != original.generation or _pointer(source) != original.pointer
                or _generation(target.lstat()) != generation or _pointer(target) != original.pointer):
            raise OSError("journal clone changed before metadata rebind")
        pointer = {**original.pointer, "source_generation": list(generation)}
        atomic_write_json(_head_path(target), pointer, durable=True)
        result[target.name] = {"head_sha256": original.head["sha256"], "verified_bytes": original.size,
                               "source_generation": list(original.generation), "target_generation": list(generation)}
    return result


def _build_encoded_head(directory, source, *, offset, end, operation, parent, epoch, observe=None):
    """Write only new content objects; a head has a bounded chunk list."""
    import pyarrow as pa

    source.seek(offset)
    chunks, compressor = [], pa.Codec("zstd", compression_level=1)
    base_size, cursor = offset, offset
    node_operation, parent_ref = operation, parent
    reference = None
    chunk_count = 0

    def seal_node():
        nonlocal chunks, base_size, node_operation, parent_ref, reference
        node = {"contract": CONTRACT, "operation": node_operation, "epoch": epoch,
                "parent": parent_ref, "base_size": base_size, "size_bytes": cursor,
                "chunks": chunks}
        body = json.dumps(node, separators=(",", ":"), allow_nan=False).encode()
        if len(body) > MAX_HEAD_BYTES:
            raise ValueError("journal node exceeds metadata budget")
        reference, _created = _put_object(directory, body)
        parent_ref, base_size, node_operation, chunks = reference, cursor, "append", []

    while cursor < end:
        if chunk_count >= MAX_CHUNKS:
            raise ValueError("journal chunk inventory exceeds bounds")
        if len(chunks) == _SNAPSHOT_CHUNKS_PER_NODE:
            seal_node()
        expected = min(CHUNK_BYTES, end - cursor)
        raw = source.read(expected)
        if len(raw) != expected:
            raise OSError("journal source truncated during immutable publication")
        encoded = compressor.compress(raw, asbytes=True)
        content, _created = _put_object(directory, encoded, suffix=".zst")
        chunks.append({**content, "raw_sha256": hashlib.sha256(raw).hexdigest(), "raw_size_bytes": len(raw)})
        if observe is not None:
            observe(cursor, raw)
        cursor += len(raw)
        chunk_count += 1
    seal_node()
    return reference


def _sync_directory(path: Path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_projection_head(path, pointer):
    pointer_path = _head_path(path)
    atomic_write_json(pointer_path, pointer, durable=True)
    marker = pointer_path.with_suffix(".enrolled")
    if not marker.exists():
        atomic_write_json(marker, {"contract": CONTRACT, "journal": path.name}, durable=True)


def publish_snapshot(path: Path, *, operation: str, before_generation=None, expected_parent=None) -> dict:
    """Seal an authorized completed mutation; never modify a financial byte.

    Caller must hold the canonical journal/maintenance write lease. Append
    admission requires the exact BEFORE-write generation supplied by that
    owner. Unknown/same-inode rewrites cannot establish this parent proof.
    Initial enrollment/replacement scans every source byte in bounded chunks.
    Large generations seal successive nodes of one epoch, with just one
    pointer commit after the complete stream is stable. A failed intermediate
    seal can leave unreachable objects, never a partially enrolled history.
    No writer switch, GC, cleanup, broker call or financial repair occurs here.
    """
    path = Path(path)
    if operation not in {"seed", "append", "replace"}:
        raise ValueError("unknown journal operation")
    previous = _pointer(path) if managed(path) else None
    if operation == "seed" and previous is not None:
        raise ValueError("journal already enrolled")
    if operation != "seed" and previous is None:
        raise ValueError("journal is not enrolled")
    if operation == "replace" and previous.get("sealed_prefix_bytes"):
        raise ValueError("restore a dense private projection before replacing a sealed paper journal")
    parent = previous["head"] if previous else None
    if expected_parent is not None and (parent or {}).get("sha256") != expected_parent:
        raise OSError("journal parent compare-and-set rejected")
    offset, epoch = 0, uuid.uuid4().hex
    if operation == "append":
        if before_generation is None or tuple(previous["source_generation"]) != tuple(before_generation):
            raise OSError("append lacks exact prior journal generation")
        with _objects(path.parent) as directory:
            old_node = _read_node(directory, parent)
        offset, epoch = old_node["size_bytes"], old_node["epoch"]
    folder = path.parent / DIRECTORY
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    (path.parent / HEADS).mkdir(mode=0o700, exist_ok=True)
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as source, _objects(path.parent) as directory:
        before = os.fstat(source.fileno())
        if not stat.S_ISREG(before.st_mode) or not offset <= before.st_size <= MAX_SOURCE_BYTES:
            raise ValueError("journal source is not a complete regular projection")
        if operation == "append" and tuple(_generation(before)[:2]) != tuple(before_generation[:2]):
            raise OSError("append replaced its journal projection")
        reference = _build_encoded_head(directory, source, offset=offset, end=before.st_size,
                                        operation=operation, parent=parent, epoch=epoch)
        generation = list(_generation(before))
        if (tuple(generation) != _generation(os.fstat(source.fileno()))
                or tuple(generation) != _generation(path.lstat())):
            raise OSError("journal source changed during immutable publication")
        os.fsync(directory)
        # Persist newly created child directory names before a head can name
        # their objects. The small pointer has its own directory barrier too.
        _sync_directory(path.parent)
    # CAS again immediately before the pointer. External source/maintenance
    # ownership is mandatory; atomics alone cannot serialize competing writers.
    if previous is not None and _pointer(path) != previous:
        raise OSError("journal head changed before pointer publication")
    if tuple(generation) != _generation(path.lstat()):
        raise OSError("journal source changed before pointer publication")
    pointer = {"contract": CONTRACT, "journal": path.name, "head": reference, "source_generation": generation}
    if previous and previous.get("sealed_prefix_bytes"):
        pointer["sealed_prefix_bytes"] = previous["sealed_prefix_bytes"]
    _write_projection_head(path, pointer)
    return pointer


def _require_sparse_range(fd, sealed: int):
    """The first partial block may contain the hot tail; older blocks may not."""
    block = os.fstatvfs(fd).f_frsize
    try:
        first_data = os.lseek(fd, 0, os.SEEK_DATA)
    except OSError as exc:
        if exc.errno != errno.ENXIO:
            raise
        first_data = os.fstat(fd).st_size
    if first_data < sealed // block * block:
        raise ValueError("projection still allocates an archived block")


def _write_all(stream, data):
    if stream.write(data) != len(data):
        raise OSError("short write while copying paper journal tail")


def stage_sparse_signal_journal(source: Path, target: Path, *, sealed_prefix_bytes: int,
                                expected_generation: tuple[int, ...]) -> dict:
    """Build a new private exact-byte projection, never punch or modify the source.

    The maintenance owner must supply a completed-session boundary and the
    exact durable generation, then independently admit the whole candidate
    before any directory exchange. No financial ACK or backup retirement is
    performed here. A partial candidate is not a live journal.
    """
    source, target = Path(source), Path(target)
    if (source.name != SPARSE_JOURNAL or target.name != SPARSE_JOURNAL
            or source.resolve() == target.resolve() or target.parent.resolve(strict=True) != target.parent
            or target.exists() or managed(target)):
        raise ValueError("a distinct, unredirected, new private signal journal is required")
    parent = target.parent.lstat()
    if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.geteuid() or parent.st_mode & 0o022:
        raise ValueError("the signal journal candidate directory is not private")
    if (not isinstance(expected_generation, tuple) or len(expected_generation) != 5
            or any(type(value) is not int for value in expected_generation)
            or type(sealed_prefix_bytes) is not int
            or not 0 < sealed_prefix_bytes <= expected_generation[2] <= MAX_SOURCE_BYTES):
        raise ValueError("invalid committed signal journal and archive boundary")
    whole, old, line_count = hashlib.sha256(), hashlib.sha256(), 0
    with open_paper_journal(source, "rb") as previous:
        def verify_source():
            if (_generation(os.fstat(previous.fileno())) != expected_generation
                    or _generation(source.lstat()) != expected_generation):
                raise OSError("signal journal changed outside the admitted generation")

        verify_source()
        for boundary in {sealed_prefix_bytes, expected_generation[2]}:
            previous.seek(boundary - 1)
            if previous.read(1) != b"\n":
                raise ValueError("signal journal boundary is not a complete JSONL record")
        (target.parent / DIRECTORY).mkdir(mode=0o700, exist_ok=True)
        (target.parent / HEADS).mkdir(mode=0o700, exist_ok=True)
        fd = os.open(target, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w+b") as output, _objects(target.parent) as directory:
            output.seek(sealed_prefix_bytes)

            def observe(offset, block):
                nonlocal line_count
                whole.update(block)
                line_count += block.count(b"\n")
                archived = min(len(block), max(0, sealed_prefix_bytes - offset))
                old.update(block[:archived])
                if archived < len(block):
                    _write_all(output, block[archived:])

            reference = _build_encoded_head(directory, previous, offset=0, end=expected_generation[2],
                operation="seed", parent=None, epoch=uuid.uuid4().hex, observe=observe)
            output.flush()
            os.ftruncate(fd, expected_generation[2])  # also required when no hot rows remain
            os.fsync(fd)
            info = os.fstat(fd)
            _require_sparse_range(fd, sealed_prefix_bytes)
            generation = _generation(info)
            os.fsync(directory)
        verify_source()
        _sync_directory(target.parent)
        if _generation(target.lstat()) != generation or managed(target):
            raise OSError("sparse candidate changed before metadata publication")
        pointer = {"contract": CONTRACT, "journal": target.name, "head": reference,
                   "source_generation": list(generation), "sealed_prefix_bytes": sealed_prefix_bytes}
        _write_projection_head(target, pointer)
        snapshot = JournalSnapshot(target)
        readback, read_count = hashlib.sha256(), 0

        def check_block(block):
            nonlocal read_count
            readback.update(block)
            read_count += block.count(b"\n")

        with _JournalReader(snapshot) as reader:
            _check_raw_projection(target, reader.fileno(), snapshot.chunks,
                sealed_prefix_bytes=sealed_prefix_bytes, observe=check_block)
            _require_sparse_range(reader.fileno(), sealed_prefix_bytes)
        if (readback.digest() != whole.digest() or read_count != line_count or _pointer(target) != pointer):
            raise OSError("independent sparse journal readback differs")
        verify_source()
    return {"source_generation": list(expected_generation), "candidate_generation": list(generation),
            "sealed_prefix_bytes": sealed_prefix_bytes, "sealed_prefix_sha256": old.hexdigest(),
            "logical_bytes": snapshot.size, "logical_sha256": whole.hexdigest(), "line_count": line_count,
            "raw_tail_bytes": snapshot.size - sealed_prefix_bytes, "raw_allocated_bytes": info.st_blocks * 512,
            "head_sha256": reference["sha256"], "independent_candidate_readback": True}


@contextmanager
def _pinned_raw_signal(path: Path, generation: tuple[int, ...]):
    if (path.name != SPARSE_JOURNAL or not isinstance(generation, tuple) or len(generation) != 5
            or any(type(n) is not int for n in generation) or not 0 < generation[2] <= MAX_SOURCE_BYTES):
        raise ValueError("invalid raw signal generation")
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        def check():
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or _generation(info) != generation
                    or _generation(path.lstat()) != generation or managed(path)):
                raise OSError("legacy signal source differs from the verified generation")
        check()
        yield stream
        check()


def verify_raw_signal_prefix(path: Path, *, prefix_bytes: int, expected_generation: tuple[int, ...]) -> dict:
    """One-time independent legacy prefix witness; never needed for normal rotation."""
    path = Path(path)
    digest = hashlib.sha256()
    with _pinned_raw_signal(path, expected_generation) as stream:
        if type(prefix_bytes) is not int or not 0 < prefix_bytes <= expected_generation[2]:
            raise ValueError("invalid legacy signal prefix boundary")
        remaining = prefix_bytes
        while remaining:
            block = stream.read(min(CHUNK_BYTES, remaining))
            if not block:
                raise OSError("legacy signal source truncated while checking prefix")
            digest.update(block)
            remaining -= len(block)
        if not block.endswith(b"\n"):
            raise ValueError("legacy signal prefix ends inside a JSONL record")
    return {"source": str(path.resolve(strict=True)), "source_generation": list(expected_generation),
            "prefix_bytes": prefix_bytes, "prefix_sha256": digest.hexdigest()}


def _share_immutable_signal_objects(parent: JournalSnapshot, directory: int):
    # Copies only links to the verified read-only content graph, never the raw
    # projection. This same-device candidate is NOT an independent backup.
    with _objects(parent.path.parent) as prior:
        def inherit(name, *, maximum):
            before = os.stat(name, dir_fd=prior, follow_symlinks=False)
            if (not stat.S_ISREG(before.st_mode) or before.st_mode & 0o222
                    or not 0 < before.st_size <= maximum):
                raise ValueError("signal ancestor object is not immutable")
            digest, suffix = name.split(".")
            _read_object(prior, {"sha256": digest, "size_bytes": before.st_size}, cache=False, suffix="." + suffix)
            os.link(name, name, src_dir_fd=prior, dst_dir_fd=directory, follow_symlinks=False)
            linked = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if _generation(before)[:4] != _generation(linked)[:4] or linked.st_mode != before.st_mode:
                raise OSError("signal ancestor changed during reuse")

        for digest in parent.ancestors:
            inherit(digest + ".json", maximum=MAX_HEAD_BYTES)
        for digest in {chunk["sha256"] for chunk in parent.chunks}:
            inherit(digest + ".zst", maximum=MAX_ENCODED_CHUNK_BYTES)


def stage_signal_journal_successor(source: Path, parent: Path, target: Path, *, sealed_prefix_bytes: int,
                                   parent_readback: dict, source_prefix: dict) -> dict:
    """Import only the suffix of a legacy stream into an accepted sparse base.

    Both input receipts must be obtained from the maintenance owner's verified
    readbacks, not inferred from inode/length growth. The old prefix is reused
    by hash; only new bytes are encoded, decoded and compared. Readers of the
    live ledger are unaffected. Deployment and backup recovery are separate.
    """
    source, parent, target = map(Path, (source, parent, target))
    folder = target.parent.lstat()
    if (source.name != SPARSE_JOURNAL or parent.name != SPARSE_JOURNAL or target.name != SPARSE_JOURNAL
            or target.parent.resolve(strict=True) != target.parent or not stat.S_ISDIR(folder.st_mode)
            or folder.st_uid != os.geteuid() or folder.st_mode & 0o077 or any(target.parent.iterdir())):
        raise ValueError("signal successor requires a distinct empty private candidate directory")
    previous = JournalSnapshot(parent)
    base_size = previous.size
    generation = tuple(source_prefix["source_generation"])
    old_sha = parent_readback.get("logical_sha256")
    if (parent_readback.get("independent_candidate_readback") is not True
            or parent_readback.get("candidate_generation") != list(previous.generation)
            or parent_readback.get("head_sha256") != previous.head["sha256"]
            or parent_readback.get("logical_bytes") != base_size or previous.sealed_prefix_bytes != base_size
            or not 0 < base_size or not isinstance(old_sha, str) or len(old_sha) != 64
            or any(c not in "0123456789abcdef" for c in old_sha)
            or source_prefix.get("source") != str(source.resolve(strict=True))
            or source_prefix.get("prefix_bytes") != base_size or source_prefix.get("prefix_sha256") != old_sha
            or len(generation) != 5 or type(generation[2]) is not int or type(sealed_prefix_bytes) is not int
            or not base_size <= sealed_prefix_bytes <= generation[2] or base_size == generation[2]
            or previous.generation[0] != folder.st_dev):
        raise ValueError("signal successor needs an exact verified prefix and an advancing committed generation")
    delta, line_count = hashlib.sha256(), 0
    with _pinned_raw_signal(source, generation) as previous_raw, _JournalReader(previous):
        for boundary in {base_size, sealed_prefix_bytes, generation[2]}:
            if os.pread(previous_raw.fileno(), 1, boundary - 1) != b"\n":
                raise ValueError("signal successor boundary is not a complete JSONL record")
        (target.parent / DIRECTORY).mkdir(mode=0o700)
        (target.parent / HEADS).mkdir(mode=0o700)
        fd = os.open(target, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w+b") as output, _objects(target.parent) as directory:
            _share_immutable_signal_objects(previous, directory)
            output.seek(sealed_prefix_bytes)

            def observe(offset, block):
                nonlocal line_count
                delta.update(block)
                line_count += block.count(b"\n")
                archived = min(len(block), max(0, sealed_prefix_bytes - offset))
                if archived < len(block):
                    _write_all(output, block[archived:])

            reference = _build_encoded_head(directory, previous_raw, offset=base_size, end=generation[2],
                operation="append", parent=previous.head, epoch=previous.epoch, observe=observe)
            output.flush()
            os.ftruncate(fd, generation[2])
            os.fsync(fd)
            info = os.fstat(fd)
            _require_sparse_range(fd, sealed_prefix_bytes)
            candidate_generation = _generation(info)
            os.fsync(directory)
        _sync_directory(target.parent)
        pointer = {**previous.pointer, "head": reference, "source_generation": list(candidate_generation),
                   "sealed_prefix_bytes": sealed_prefix_bytes}
        _write_projection_head(target, pointer)
        readback = JournalSnapshot(target, minimum_offset=base_size)
        observed, observed_lines = hashlib.sha256(), 0

        def check_block(block):
            nonlocal observed_lines
            observed.update(block)
            observed_lines += block.count(b"\n")

        if (_pointer(parent) != previous.pointer or readback.pointer != pointer
                or readback.epoch != previous.epoch or readback.covered_start != base_size):
            raise OSError("inherited signal source or successor lineage changed")
        with _JournalReader(readback) as reader:
            _check_raw_projection(target, reader.fileno(), readback.chunks, sealed_prefix_bytes=sealed_prefix_bytes,
                                  start_offset=base_size, observe=check_block)
            _require_sparse_range(reader.fileno(), sealed_prefix_bytes)
            reader._check()
        if observed.digest() != delta.digest() or observed_lines != line_count or _pointer(target) != pointer:
            raise OSError("signal successor tail failed independent readback")
    return {"source_generation": list(generation), "candidate_generation": list(candidate_generation),
            "prefix_bytes": base_size, "prefix_sha256": old_sha, "prefix_head_sha256": previous.head["sha256"],
            "delta_bytes": generation[2] - base_size, "delta_sha256": delta.hexdigest(), "delta_lines": line_count,
            "sealed_prefix_bytes": sealed_prefix_bytes, "logical_bytes": generation[2],
            "raw_tail_bytes": generation[2] - sealed_prefix_bytes, "raw_allocated_bytes": info.st_blocks * 512,
            "head_sha256": reference["sha256"], "candidate_delta_readback": True,
            "independent_backup_verified": False, "promotion_authorized": False}


def stage_signal_projection_rotation(source: Path, projection: Path, *, sealed_prefix_bytes: int,
                                     expected_generation: tuple[int, ...]) -> dict:
    """Stage the next physical tail, reusing the unchanged immutable head.

    Only the previously retained hot range is decoded/compared. All older
    bytes remain in the SAME accepted object chain. This prepares one detached
    file; publishing, stopping writers and retiring the prior inode are still
    the maintenance owner's responsibility.
    """
    source, projection = Path(source), Path(projection)
    if (source.name != SPARSE_JOURNAL or projection.parent != source.parent
            or not projection.name.startswith(".signals-projection-") or projection.exists()):
        raise ValueError("rotation requires a new detached signal projection on the same filesystem")
    pointer = _pointer(source)
    previous_sealed = pointer.get("sealed_prefix_bytes", 0)
    if (tuple(pointer["source_generation"]) != expected_generation or not previous_sealed
            or type(sealed_prefix_bytes) is not int
            or not previous_sealed < sealed_prefix_bytes <= expected_generation[2]):
        raise ValueError("rotation requires the exact committed head and an advancing closed boundary")
    digest, retained = hashlib.sha256(), hashlib.sha256()
    logical_size = expected_generation[2]
    with open_paper_journal_range(source, minimum_offset=previous_sealed) as logical:
        snapshot = snapshot_of(logical)
        if snapshot.pointer != pointer or _generation(os.fstat(logical.fileno())) != expected_generation:
            raise OSError("rotation source differs from the accepted head")
        for boundary in {sealed_prefix_bytes, logical_size}:
            logical.seek(boundary - 1)
            if logical.read(1) != b"\n":
                raise ValueError("rotation boundary is not a complete JSONL record")
        logical.seek(previous_sealed)
        fd = os.open(projection, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w+b") as output:
            output.seek(sealed_prefix_bytes)
            cursor = previous_sealed
            while cursor < logical_size:
                length = min(CHUNK_BYTES, logical_size - cursor)
                block = logical.read(length)
                if len(block) != length or block != os.pread(logical.fileno(), length, cursor):
                    raise ValueError("rotation hot bytes differ from immutable history")
                archived = min(length, max(0, sealed_prefix_bytes - cursor))
                digest.update(block[:archived])
                if archived < length:
                    _write_all(output, block[archived:])
                    retained.update(block[archived:])
                cursor += length
            output.flush()
            os.ftruncate(fd, logical_size)
            os.fsync(fd)
            _require_sparse_range(fd, sealed_prefix_bytes)
            info = os.fstat(fd)
    _sync_directory(projection.parent)
    observed = hashlib.sha256()
    fd = os.open(projection, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as readback:
        generation = _generation(info)
        if not stat.S_ISREG(os.fstat(fd).st_mode) or _generation(os.fstat(fd)) != generation:
            raise OSError("rotated candidate changed before readback")
        readback.seek(sealed_prefix_bytes)
        while block := readback.read(CHUNK_BYTES):
            observed.update(block)
        if (observed.digest() != retained.digest() or _generation(os.fstat(fd)) != generation
                or _generation(projection.lstat()) != generation):
            raise OSError("rotated candidate failed its physical tail readback")
    if _pointer(source) != pointer or _generation(source.lstat()) != expected_generation:
        raise OSError("rotation source changed before readback acceptance")
    return {"prior_pointer": pointer, "candidate_pointer": {
                **pointer, "source_generation": list(generation), "sealed_prefix_bytes": sealed_prefix_bytes},
            "newly_sealed_bytes": sealed_prefix_bytes - previous_sealed,
            "newly_sealed_sha256": digest.hexdigest(), "raw_tail_sha256": retained.hexdigest(),
            "checked_hot_bytes": logical_size - previous_sealed,
            "raw_allocated_bytes": info.st_blocks * 512, "head_reused": True}


@contextmanager
def _write_lock(path: Path):
    import fcntl
    lock_fd = os.open(path.parent / (".journal-write-" + path.name + ".lock"),
                      os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
            raise ValueError("journal mutation lock is not a regular file")
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(lock_fd)


def _read_append_intent(path: Path):
    target = _intent_path(path)
    try:
        fd = os.open(target, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        # A dangling symlink must not downgrade to an absent intent.
        if target.is_symlink():
            raise ValueError("invalid journal append intent symlink")
        return None
    with os.fdopen(fd, "rb") as handle:
        before = os.fstat(handle.fileno())
        if not stat.S_ISREG(before.st_mode) or not 0 < before.st_size <= MAX_HEAD_BYTES:
            raise ValueError("invalid journal append intent size/type")
        intent = json.loads(handle.read(MAX_HEAD_BYTES + 1))
        if (_generation(before) != _generation(os.fstat(handle.fileno()))
                or _generation(before) != _generation(target.lstat())):
            raise OSError("journal append intent changed during read")
    if (not isinstance(intent, dict)
            or set(intent) != {"contract", "journal", "parent", "head", "append_sha256", "append_size_bytes"}
            or intent["contract"] != APPEND_INTENT_CONTRACT or intent["journal"] != path.name
            or not _reference(intent["head"])
            or not _reference({"sha256": intent["append_sha256"], "size_bytes": intent["append_size_bytes"]},
                              maximum=MAX_APPEND_BYTES)):
        raise ValueError("invalid journal expected append contract")
    parent = intent["parent"]
    if not _valid_pointer(parent, path.name):
        raise ValueError("invalid journal append parent")
    with _objects(path.parent) as directory:
        old = _read_node(directory, parent["head"])
        new = _read_node(directory, intent["head"])
        if (new["operation"] != "append" or new["parent"] != parent["head"]
                or new["epoch"] != old["epoch"] or new["base_size"] != old["size_bytes"]
                or new["base_size"] != parent["source_generation"][2]
                or new["size_bytes"] - new["base_size"] != intent["append_size_bytes"]):
            raise ValueError("journal expected append lineage mismatch")
        digest = hashlib.sha256()
        for chunk in new["chunks"]:
            digest.update(_decode_chunk(directory, chunk))
        if digest.hexdigest() != intent["append_sha256"]:
            raise ValueError("journal expected append digest mismatch")
    return intent, new


def _stage_append_intent(path: Path, prior: JournalSnapshot, body: bytes):
    import pyarrow as pa
    with _objects(path.parent) as directory:
        chunks, codec = [], pa.Codec("zstd", compression_level=1)
        for offset in range(0, len(body), CHUNK_BYTES):
            raw = body[offset:offset + CHUNK_BYTES]
            reference, _created = _put_object(directory, codec.compress(raw, asbytes=True), suffix=".zst")
            chunks.append({**reference, "raw_sha256": hashlib.sha256(raw).hexdigest(), "raw_size_bytes": len(raw)})
        node = {"contract": CONTRACT, "operation": "append", "epoch": prior.epoch,
                "parent": prior.head, "base_size": prior.size, "size_bytes": prior.size + len(body), "chunks": chunks}
        encoded = json.dumps(node, separators=(",", ":"), allow_nan=False).encode()
        if len(encoded) > MAX_HEAD_BYTES or node["size_bytes"] > MAX_SOURCE_BYTES:
            raise ValueError("journal expected append exceeds bounds")
        reference, _created = _put_object(directory, encoded)
        # Object names precede the durable intent which names them. Enrolled
        # directories already exist; no parent directory is created here.
        os.fsync(directory)
    intent = {"contract": APPEND_INTENT_CONTRACT, "journal": path.name, "parent": prior.pointer,
              "head": reference, "append_sha256": hashlib.sha256(body).hexdigest(), "append_size_bytes": len(body)}
    atomic_write_json(_intent_path(path), intent, durable=True)
    return intent


def _append_bytes(path: Path, body: bytes, *, expected_generation=None):
    fd = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise ValueError("journal append requires a regular file")
        if (expected_generation is not None
                and (_generation(before) != expected_generation or _generation(path.lstat()) != expected_generation)):
            raise OSError("journal projection changed before expected append")
        view = memoryview(body)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short paper journal append")
            view = view[written:]
        os.fsync(fd)
        generation = _generation(os.fstat(fd))
        if _generation(path.lstat()) != generation or generation[2] != before.st_size + len(body):
            raise OSError("journal projection changed during expected append")
        return generation
    finally:
        os.close(fd)


def _complete_jsonl_boundary(path: Path, body: bytes, *, snapshot=None):
    """Reject a torn prior record; never invent a newline or repair its bytes."""
    if not body.endswith(b"\n"):
        raise ValueError("paper JSONL append requires a complete encoded batch")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise ValueError("paper JSONL append requires a regular file")
        if before.st_size:
            if snapshot is not None and before.st_size == snapshot.sealed_prefix_bytes:
                # First append after rotating a whole session: EOF is a
                # logical byte in the last archived chunk, not a raw zero.
                last = snapshot.read_chunk(len(snapshot.chunks) - 1)[-1:]
            else:
                last = os.pread(stream.fileno(), 1, before.st_size - 1)
            if last != b"\n":
                raise ValueError("incomplete final paper JSONL record requires explicit recovery")
        if _generation(before) != _generation(os.fstat(stream.fileno())) or _generation(before) != _generation(path.lstat()):
            raise OSError("paper JSONL boundary changed before append")
        return _generation(before)


def append_paper_journal(path: Path, body: bytes, *, expected_parent=None, require_line_boundary=False):
    """Canonical exact-byte append, with recoverable intent for enrolled views.

    Legacy appends retain their format and single raw-file fsync. Managed
    appends persist immutable expected bytes BEFORE touching the projection.
    An optional parent compare-and-set is checked under the journal write lock;
    it is never available for an unenrolled legacy projection.
    Representation recovery itself only seals bytes already present; it does
    not create missing execution data. Any source-verified financial recovery
    is a separate executor-owned operation, not an automatic journal retry.
    Financial state/commit/ACK remain the executor's separate responsibility.
    """
    path = Path(path)
    if type(body) is not bytes:
        raise TypeError("paper append requires immutable encoded bytes")
    if not body and expected_parent is not None:
        raise ValueError("journal parent comparison requires a nonempty append")
    if not body:
        return
    if not managed(path):
        if expected_parent is not None:
            raise ValueError("journal parent comparison requires an enrolled journal")
        if require_line_boundary:
            with _write_lock(path):
                generation = _complete_jsonl_boundary(path, body)
                _append_bytes(path, body, expected_generation=generation)
        else:
            _append_bytes(path, body)
        return
    if len(body) > MAX_APPEND_BYTES:
        raise ValueError("managed journal append exceeds bounded intent")
    with _write_lock(path):
        if path.name == SPARSE_JOURNAL and _reseal_intent_path(path).exists():
            raise OSError("managed signal projection requires pending reseal recovery before append")
        # Validate any retained intent before replacing it, and require the
        # exact accepted projection. An interrupted append cannot be laundered
        # into a new parent by another ordinary append attempt.
        _read_append_intent(path)
        pointer = _pointer(path)
        # The committed tip authenticates the earlier content-addressed
        # chain. Appending needs its epoch, size and last byte, not the full
        # ancestry. Cold verification and recovery still walk the full chain.
        prior = JournalSnapshot(path, minimum_offset=max(0, pointer["source_generation"][2] - 1))
        if prior.pointer != pointer:
            raise OSError("journal head changed during append admission")
        with _JournalReader(prior):
            pass
        if require_line_boundary and _complete_jsonl_boundary(path, body, snapshot=prior) != prior.generation:
            raise OSError("paper JSONL boundary differs from immutable journal head")
        if expected_parent is not None and (
                not isinstance(expected_parent, dict)
                or set(expected_parent) != {"head", "size"}
                or prior.head != expected_parent["head"]
                or type(expected_parent["size"]) is not int
                or prior.size != expected_parent["size"]):
            raise OSError("journal expected parent changed before append")
        intent = _stage_append_intent(path, prior, body)
        if _pointer(path) != prior.pointer:
            raise OSError("journal parent changed before expected append")
        generation = _append_bytes(path, body, expected_generation=prior.generation)
        if _pointer(path) != prior.pointer:
            raise OSError("journal parent changed before append head")
        atomic_write_json(_head_path(path), {**prior.pointer, "head": intent["head"],
                          "source_generation": list(generation)}, durable=True)


def recover_paper_journal_append(path: Path):
    """Idempotently seal an exact, fully written intent; never create fills.

    Hold the ordinary financial/maintenance lease as well. This independent
    cold readback compares EVERY retained byte and delta to immutable objects.
    Partial/foreign rewrites fail closed and remain untouched. Sealing a head
    is not financial recovery, publication, or permission to ACK a revision.
    """
    path = Path(path)
    if not managed(path):
        raise ValueError("append recovery requires an enrolled journal")
    with _write_lock(path):
        pending = _read_append_intent(path)
        if pending is None:
            raise ValueError("journal has no durable expected append")
        intent, new = pending
        pointer = _pointer(path)
        parent = intent["parent"]
        already_sealed = pointer["head"] == intent["head"]
        if pointer != parent and not already_sealed:
            raise OSError("journal recovery parent compare-and-set rejected")
        fd = os.open(path, os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as source:
            before = os.fstat(source.fileno())
            generation = _generation(before)
            if (not stat.S_ISREG(before.st_mode) or generation[:2] != tuple(parent["source_generation"][:2])
                    or before.st_size != new["size_bytes"]):
                raise OSError("incomplete or foreign journal projection; recovery writes no bytes")
            if already_sealed and pointer["source_generation"] != list(generation):
                raise OSError("journal changed after append seal")
            # Snapshot construction validates the entire parent chain; it does
            # not accept raw-file metadata as a substitute for byte integrity.
            prior = JournalSnapshot(path)
            chunks = prior.chunks if already_sealed else [*prior.chunks, *new["chunks"]]
            _check_raw_projection(path, source.fileno(), chunks, sealed_prefix_bytes=prior.sealed_prefix_bytes)
            if (generation != _generation(os.fstat(source.fileno()))
                    or generation != _generation(path.lstat()) or _pointer(path) != pointer):
                raise OSError("journal projection changed during recovery readback")
            # A complete matching write may have crashed before its fsync.
            # Re-establish that barrier before publishing its expected head.
            os.fsync(source.fileno())
        if (generation != _generation(path.lstat()) or _pointer(path) != pointer
                or _read_append_intent(path) != pending):
            raise OSError("journal recovery changed before head publication")
        if not already_sealed:
            atomic_write_json(_head_path(path), {**parent, "head": intent["head"],
                              "source_generation": list(generation)}, durable=True)
        else:
            # A previous process may have exited after rename but before the
            # namespace barrier. A visible matching head is not that barrier.
            directory = os.open(path.parent / HEADS, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        return {"contract": APPEND_INTENT_CONTRACT, "journal": path.name, "already_sealed": already_sealed,
                "verified_bytes": new["size_bytes"], "append_bytes": intent["append_size_bytes"],
                "head_sha256": intent["head"]["sha256"], "financial_commit_acknowledged": False}


def recover_pending_journal_heads(root: Path):
    """Startup adapter, called only under the native engine's existing lease.

    Unchanged heads cost only metadata reads. A damaged/partial intent still
    aborts restore; no enrollment or financial commit is attempted. The engine
    must subsequently run its ordinary state/ledger divergence and order-ID
    recovery checks, even if every byte-view head was successfully sealed.
    """
    root, recovered, enrolled = Path(root), [], False
    from stockagent.live.paper_signal_commit_recovery import require_completed_source_archive_recovery
    require_completed_source_archive_recovery(root)
    signal = root / SPARSE_JOURNAL
    if _reseal_intent_path(signal).exists():
        from stockagent.live.paper_signal_daily_archive import recover_reseal
        if result := recover_reseal(signal):
            recovered.append(result)
    for name in FILENAMES:
        path = root / name
        if not managed(path):
            continue
        enrolled = True
        pointer = _pointer(path)
        actual = _generation(path.lstat())
        if tuple(pointer["source_generation"]) != actual:
            if _device_only_rebind(pointer["source_generation"], actual):
                recovered.append(rebind_paper_journal_device(path))
            else:
                recovered.append(recover_paper_journal_append(path))
    if enrolled:
        # Even an already-matching pointer may be a rename whose producer
        # died before syncing this child directory. The later financial root
        # commit fsync is not a substitute for this separate directory.
        directory = os.open(root / HEADS, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    return recovered


def _device_only_rebind(before, after) -> bool:
    """A Linux device number is mount-local, not durable content identity."""
    return (len(before) == len(after) == 5 and before[0] != after[0]
            and tuple(before[1:]) == tuple(after[1:]))


def rebind_paper_journal_device(path: Path) -> dict:
    """Rebind a remounted, byte-identical sealed view under the owner lease.

    Only st_dev may differ. EVERY immutable chunk is decoded, hashed and
    compared to the original projection before its metadata pointer changes.
    An inode/size/time change, partial append, replacement, corrupt object or
    concurrent write still fails closed. No projection, intent, financial
    state or ACK is rewritten, and the accepted content head stays identical.
    """
    path = Path(path)
    if not managed(path):
        raise ValueError("device rebind requires an enrolled journal")
    with _write_lock(path):
        pointer = _pointer(path)
        expected = pointer["source_generation"]
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as source:
            info = os.fstat(source.fileno())
            generation = _generation(info)
            if not stat.S_ISREG(info.st_mode) or not _device_only_rebind(expected, generation):
                raise OSError("journal device rebind requires otherwise identical metadata")
            snapshot = JournalSnapshot(path)
            _check_raw_projection(path, source.fileno(), snapshot.chunks,
                                  sealed_prefix_bytes=snapshot.sealed_prefix_bytes)
            if (generation != _generation(os.fstat(source.fileno()))
                    or generation != _generation(path.lstat()) or _pointer(path) != pointer):
                raise OSError("journal changed during verified device rebind")
            os.fsync(source.fileno())
        if generation != _generation(path.lstat()) or _pointer(path) != pointer:
            raise OSError("journal changed before device rebind publication")
        atomic_write_json(_head_path(path), {**pointer, "source_generation": list(generation)}, durable=True)
        return {"contract": "paper_journal_verified_device_rebind_v1", "journal": path.name,
                "verified_bytes": generation[2], "previous_generation": list(expected),
                "source_generation": list(generation), "head_sha256": pointer["head"]["sha256"],
                "projection_bytes_written": 0, "financial_commit_acknowledged": False}


@contextmanager
def journal_write_transaction(path: Path, *, operation: str):
    """Reader-first adapter for existing canonical mutation owners.

    There is no automatic enrollment. Legacy journals retain their existing
    path. Enrolled journals serialize pointer publication and refuse unknown
    mutations before a new write. A crash between projection fsync and head
    publication remains a fail-closed recovery condition, not an empty book.
    Existing financial/maintenance leases and commit/ACK remain mandatory.
    """
    path = Path(path)
    if operation not in {"append", "replace"}:
        raise ValueError("unknown journal mutation operation")
    if not managed(path):
        yield
        return
    with _write_lock(path):
        prior = JournalSnapshot(path)
        with _JournalReader(prior):
            pass
        if operation == "replace" and prior.sealed_prefix_bytes:
            raise ValueError("restore a dense private projection before replacing a sealed paper journal")
        yield
        if _generation(path.lstat()) != prior.generation:
            publish_snapshot(path, operation=operation, before_generation=prior.generation,
                             expected_parent=prior.head["sha256"])
