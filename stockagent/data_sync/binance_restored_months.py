"""Opt-in readback from an owner's verified tree and managed spot months.

Hold the original publication and retention locks and a stationary private
scratch tree. Only managed spot/SYMBOL/YYYY-MM.parquet roots apply. The
transition and each expected digest come from independent approvals. A month
reference is mandatory: never fall back to an older retained flat file.
This code cannot switch a head, grant a retry or attest to other consumers.
"""

from contextlib import closing
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
import stat
import re
import polars as pl
import pyarrow as pa

from stockagent.data.tw_public_incremental import table_content_sha256
from stockagent.data.partitioned_parquet import ParquetSource, manifest_path
from stockagent.data.working_parquet import reference_path
from stockagent.data_sync import binance_closed_month as closed
from stockagent.data_sync import binance_working_month as managed
from stockagent.data_sync import packed_publication_recovery as recovery
from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash


def require(ok, why):
    if not ok:
        raise ValueError(why)


def exact(value):
    require(type(value) is str and re.fullmatch("[0-9a-f]{64}", value), "digest")


@dataclass(frozen=True, slots=True)
class Month:
    symbol: str
    month: str
    reference: str
    manifest: str
    ordered_values: str
    legacy: str | None

    def __post_init__(self):
        require(type(self.month) is type(self.symbol) is str, "scope")
        closed._period(self.month, self.symbol)
        for item in (self.reference, self.manifest, self.ordered_values):
            exact(item)
        if self.legacy is not None:
            exact(self.legacy)

    def path(self, root):
        return root / "spot" / self.symbol / (self.month + ".parquet")


def _control(logical, request):
    require(logical.parent.resolve(strict=True) == logical.parent, "redirected parent")
    side = manifest_path(logical)
    ref = reference_path(logical)
    require(not side.is_symlink() and not side.exists(), "ambiguous month")
    require(ref.is_file() and not ref.is_symlink(), "working reference missing")
    first = payload_info(ref)
    require(0 < first["size"] <= 16384, "reference length")
    raw = ref.read_bytes()
    require(
        first == payload_info(ref) and sha256(raw).hexdigest() == request.reference,
        "working reference digest",
    )
    record = json.loads(raw)
    require(record["source_sha256"] == request.manifest, "selected manifest")
    require(not logical.is_symlink(), "legacy link")
    original = record.get("preserved_legacy")
    if request.legacy is None:
        require(not logical.exists() and original is None, "legacy mismatch")
        legacy = None
    else:
        require(logical.is_file() and type(original) is dict, "missing legacy")
        legacy = payload_info(logical)
        require(
            original["path"] == logical.name
            and type(original["bytes"]) is int
            and legacy["size"] == original["bytes"] <= 64 << 20
            and original["sha256"]
            == request.legacy
            == stable_payload_hash(logical, legacy),
            "legacy mismatch",
        )
    return record, first, legacy


def _identity(source, record, request, count):
    require(
        source.byte_sha256 == request.manifest and type(source.manifest) is dict,
        "generation",
    )
    manifest = source.manifest
    identity = manifest["source_identity"]
    days = list(range(1, count // closed._DAY + 1))
    require(
        type(record.get("rows")) is int and record["rows"] == source.rows == count,
        "full month accounting",
    )
    require(
        closed._json(identity) == closed._json(record["source_identity"])
        and identity["contract"] == identity["working_layout"] == managed._LAYOUT
        and (identity["month"], identity["symbol"]) == (request.month, request.symbol)
        and type(identity["partition_rows"]) is int
        and identity["partition_rows"] == manifest["partition_rows"] == closed._DAY
        and len(source.members) == len(days)
        and closed._json(identity["days"]) == closed._json(days)
        and all(m["rows"] == closed._DAY for m in manifest["members"]),
        "day selection",
    )
    exact(identity["days_sha256"])
    if identity["base_sha256"] is not None:
        exact(identity["base_sha256"])


def _verify_day(table, expected):
    require(
        table.num_rows == closed._DAY
        and table_content_sha256(table) == expected["values_sha256"],
        "day values",
    )


def _one_day(stream, members):
    pending = []
    rows = 0
    day = 0
    for batch in stream:
        require(0 < batch.num_rows <= closed._DAY, "batch size")
        i = 0
        while i < batch.num_rows:
            take = min(batch.num_rows - i, closed._DAY - rows)
            pending.append(batch.slice(i, take))
            rows += take
            i += take
            if rows == closed._DAY:
                require(day < len(members), "too many days")
                table = pa.Table.from_batches(pending)
                _verify_day(table, members[day])
                yield pl.from_arrow(table, rechunk=False)
                del table
                day += 1
                rows = 0
                pending = []
    require(rows == 0 and day == len(members), "incomplete day")


# The reference digest interleaves each numeric row with a typed JSON
# suffix. Keep the exact bytes. Never reduce prices or cast times to float.
# Cap transient encoding at one MiB; this is not a limit on accepted inputs.
_BLOCK_BYTES = 1024**2


def _scalar_day(digest, frame):
    last = None
    for row in frame.iter_rows():
        digest.update(closed._NUMBERS.pack(*row[:11]))
        rest = row[11:]
        if rest != last:
            data = closed._json(rest)
            token = len(data).to_bytes(4, "big") + data
            last = rest
        digest.update(token)


def _add_day(digest, frame):
    """The caller has checked an exact day, schema, grid and source run."""
    # Only 'ignore' can still differ in the suffix after _grid. An odd
    # provider value still has to be represented, never filled or discarded.
    if frame["ignore"].n_unique() != 1:
        return _scalar_day(digest, frame)
    payload = closed._json(frame.row(0)[11:])
    width = closed._NUMBERS.size + 4 + len(payload)
    if width * frame.height > _BLOCK_BYTES:
        return _scalar_day(digest, frame)
    import numpy as np

    names = frame.columns[:11]
    require(closed._NUMBERS.format == ">q5dqdq2d", "binary encoding changed")
    token = len(payload).to_bytes(4, "big") + payload
    layout = np.dtype(
        [(key, ">i8" if i in (0, 6, 8) else ">f8") for i, key in enumerate(names)]
        + [("suffix", "u1", (len(token),))],
        align=False,
    )
    require(layout.itemsize == width, "unexpected row padding")
    block = np.empty(frame.height, dtype=layout)
    for name in names:
        block[name] = frame[name].to_numpy()
    block["suffix"] = np.frombuffer(token, dtype="u1")
    digest.update(memoryview(block).cast("B"))


def _stream(source, request, first, count):
    # Same binary contract as compare_month, preserving IEEE bits including
    # negative zero. Scope is a complete month even when Arrow splits a day.
    result = None
    rows = 0
    with closing(
        source.iter_batches(batch_size=closed._DAY, use_threads=False)
    ) as batches:
        for frame in _one_day(batches, source.manifest["members"]):
            closed._layout(frame, (closed._DAY,))
            require(rows + frame.height <= count, "too many days")
            closed._grid(frame, first, request.symbol, offset=rows)
            if result is None:
                schema = sha256(
                    closed._json(
                        [(key, str(dtype)) for key, dtype in frame.schema.items()]
                    )
                ).digest()
                result = sha256(b"spot_daily_rows_v1\0" + schema)
            _add_day(result, frame)
            rows += frame.height
            del frame
    require(rows == count and result is not None, "incomplete stream")
    return result.hexdigest()


def _full(source, request):
    table = source.read(use_threads=False)
    for i, member in enumerate(source.manifest["members"]):
        _verify_day(table.slice(i * closed._DAY, closed._DAY), member)
    frame = pl.from_arrow(table, rechunk=False)
    return closed.compare_month(
        frame, frame, month=request.month, symbol=request.symbol
    )["ordered_values_sha256"]


def _stationary(entries):
    for path, expected in entries:
        if expected is None:
            require(not path.is_symlink() and not path.exists(), "unexpected file")
        else:
            require(
                path.resolve(strict=True) == path and payload_info(path) == expected,
                "input changed",
            )


def _audit_month(root, request, *, stream):
    require(type(request) is Month and type(stream) is bool, "request")
    logical = request.path(root)
    first, count = closed._period(request.month, request.symbol)
    record, ref, legacy = _control(logical, request)
    with ParquetSource(logical, verify_cache=False) as src:
        _identity(src, record, request, count)
        pins = [
            (logical, legacy),
            (reference_path(logical), ref),
            (manifest_path(logical), None),
            (src.path, src.before),
            *zip(src.members, src.signatures, strict=True),
        ]
        value = _stream(src, request, first, count) if stream else _full(src, request)
        require(value == request.ordered_values, "approved row values")
    _stationary(pins)
    return dict(
        month=request.month,
        symbol=request.symbol,
        rows=count,
        days=count // closed._DAY,
        reference=request.reference,
        manifest=request.manifest,
        legacy=request.legacy,
        ordered_values=value,
    ), pins


def scope_digest(event, state, requests):
    """Construct only at the owner from approved inputs, never from restored data."""

    require(type(event) is recovery.Transition, "transition")
    require(
        type(state) is str and state in ("base_visible", "candidate_visible"),
        "visible state",
    )
    require(
        type(requests) is tuple
        and requests
        and all(type(x) is Month for x in requests),
        "requests",
    )
    keys = [(r.symbol, r.month) for r in requests]
    require(len(set(keys)) == len(keys), "duplicate month")
    return sha256(
        closed._json(
            [
                "closed-working-months.v1",
                sha256(event.encode()).hexdigest(),
                state,
                [asdict(x) for x in requests],
            ]
        )
    ).hexdigest()


def _private(root):
    current = root.lstat()
    require(
        stat.S_ISDIR(current.st_mode)
        and current.st_uid == os.geteuid()
        and stat.S_IMODE(current.st_mode) == 0o700
        and root.resolve(strict=True) == root,
        "private root",
    )
    return (current.st_dev, current.st_ino, current.st_ctime_ns)


def verify_selected(
    cold, event, root, requests, *, state, expected_scope, guard, build, stream=True
):
    """One verified packed tree, bounded day decode, all results or no result.

    The caller holds both native locks throughout. The guard must check
    owner approval without writing. It is not an independent source witness.
    The private tree stays exclusively owned until after the last check.
    """
    exact(expected_scope)
    require(callable(guard) and type(stream) is type(build) is bool, "options")
    require(expected_scope == scope_digest(event, state, requests), "scope binding")

    initial = _private(root)
    anchored = initial

    def checkpoint():
        require(guard() is None, "owner guard")
        require(_private(root) == anchored, "private root changed")

    checkpoint()
    choice, fixed, seen = recovery._resolve(cold, event)
    require(choice == state, "visible generation")
    inspect = recovery.reconstruct_visible if build else recovery.verify_visible
    proof = inspect(cold, event, root)
    # Populating our empty tree changes the root ctime. A pre-existing
    # verified tree must remain unchanged throughout the entire readback.
    if build:
        anchored = _private(root)
        require(anchored[:2] == initial[:2], "private root changed")
    require(
        proof["state"] == choice and proof["manifest_sha256"] == fixed.manifest_sha256,
        "reconstruction moved",
    )
    checkpoint()
    observations = []
    checks = []
    for request in requests:
        row, watch = _audit_month(root, request, stream=stream)
        observations.append(row)
        checks.extend(watch)
        checkpoint()
    # Close over earlier months as well. An unchanged newer member alone
    # says nothing about the months that completed before it.
    _stationary(checks)
    final, newest, now = recovery._resolve(cold, event)
    require(
        (choice, seen, fixed.manifest_sha256) == (final, now, newest.manifest_sha256),
        "publication changed",
    )
    require(_private(root) == anchored, "private root changed")
    return dict(
        contract="stockagent.selected_working_months.v1",
        scope=expected_scope,
        tree=proof,
        selected=observations,
        verified_rows=sum(r["rows"] for r in observations),
        verified_day_values=sum(r["days"] for r in observations),
        update_history_replayed=False,
        upstream_authenticated=False,
        deployment_approved=False,
        retirement_approved=False,
    )
