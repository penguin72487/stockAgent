"""Reconcile admitted updates with immutable spot month generations.

Run on the same private tree and under the same owner locks as verify_selected.
The owner independently retains the reference bytes and day batch identities
in sequence, and supplies the approved input days. A matching history proves
consistency with those inputs, not upstream authenticity or execution of a retry.
There is no publisher, global cache or certification of other source files here.
"""

from dataclasses import asdict, dataclass
from datetime import datetime
from hashlib import sha256
import json, re

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from stockagent.data import working_parquet as working
from stockagent.data.partitioned_parquet import (
    ParquetSource,
    manifest_path,
    ROW_PARTS_CONTRACT,
)
from stockagent.data.tw_public_incremental import table_content_sha256
from stockagent.data_sync import binance_closed_month as closed
from stockagent.data_sync import binance_working_month as managed
from stockagent.data_sync import binance_restored_months as restored
from stockagent.data_sync.binance_restored_months import require, exact, Month
from stockagent.data_sync.immutable_cache_files import payload_info

# Keep each decoded month within the provider's logical batch envelope.
# At most the previous and incoming month states overlap. Bound the number
# of retained file identities and reports as well. Longer histories can be
# split at an independently approved managed generation. This is not an
# RSS limit: Arrow, Polars, footer scratch and owner inputs are additional.
_MAX_UPDATES = 64
_MONTH_BYTES = managed._MAX_BYTES


def _pin(raw):
    require(type(raw) is bytes and 0 < len(raw) <= 16384, "expected reference bytes")
    return sha256(raw).hexdigest()


@dataclass(frozen=True, slots=True)
class Update:
    attempt: str
    base: str | None
    days: str
    reference: bytes

    def __post_init__(self):
        require(
            type(self.attempt) is str
            and re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", self.attempt),
            "attempt",
        )
        if self.base is not None:
            exact(self.base)
        exact(self.days)
        _pin(self.reference)


def history_digest(target, initial, updates, *, scope):
    """Pin the order at the owner, independently of the readback destination."""
    exact(scope)
    require(
        type(target) is Month
        and type(updates) is tuple
        and 0 < len(updates) <= _MAX_UPDATES
        and all(type(x) is Update for x in updates),
        "history",
    )
    require(len({x.attempt for x in updates}) == len(updates), "duplicate attempt")
    origin = None if initial is None else _pin(initial)
    sequence = [[u.attempt, u.base, u.days, _pin(u.reference)] for u in updates]
    require(sequence[-1][-1] == target.reference, "last reference")
    return sha256(
        closed._json(["spot-month-history.v1", scope, asdict(target), origin, sequence])
    ).hexdigest()


@dataclass(slots=True)
class _Day:
    frame: pl.DataFrame
    clock: datetime
    values: str
    member: str | None
    schema: bytes | None
    charge: int


def _day(frame, first, n, symbol, member=None, schema=None):
    day, clock = managed._validated(frame, first, n, symbol)
    table = frame.to_arrow()
    return day, _Day(
        frame,
        clock,
        table_content_sha256(table),
        member,
        schema,
        max(table.nbytes, frame.estimated_size()),
    )


def _table(path, maximum, remaining):
    # Read a physical member, never resolve a retained flat file through
    # the current logical working reference.
    with pq.ParquetFile(path) as file:
        metadata = file.metadata
        require(
            0 < metadata.num_rows <= maximum and not metadata.num_rows % closed._DAY,
            "member row count",
        )
        require(
            not any(
                metadata.row_group(i).column(j).file_path
                for i in range(metadata.num_row_groups)
                for j in range(metadata.num_columns)
            ),
            "external member",
        )
        empty = pa.Table.from_batches([], schema=file.schema_arrow)
        closed._layout(pl.from_arrow(empty), (0,))
        require(
            0 < remaining
            and 0
            < sum(
                metadata.row_group(i).total_byte_size
                for i in range(metadata.num_row_groups)
            )
            <= _MONTH_BYTES,
            "parquet size",
        )
        batches = []
        for batch in file.iter_batches(batch_size=256, use_threads=False):
            remaining -= batch.nbytes
            require(remaining >= 0, "decoded month budget")
            batches.append(batch)
        return pa.Table.from_batches(batches)


def _flat(path, pin, first, n, symbol):
    require(payload_info(path) == pin, "legacy changed")
    table = _table(path, n, _MONTH_BYTES)
    require(
        0 < table.num_rows <= n and not table.num_rows % closed._DAY, "legacy length"
    )
    state = {}
    data = pl.from_arrow(table, rechunk=False)
    require(data.estimated_size() <= _MONTH_BYTES, "decoded month budget")
    for frame in data.iter_slices(closed._DAY):
        day, item = _day(frame, first, n, symbol)
        require(not state or day > max(state), "legacy order")
        state[day] = item
    return state


def _plan(previous, frames, expected, target):
    incoming, batch = managed._prepare(frames, target.month, target.symbol)
    require(batch == expected, "day batch")
    changes = {}
    replaced = []
    for day, (frame, clock) in sorted(incoming.items()):
        if day in previous:
            old = previous[day]
            if not managed._wins(old.frame, old.clock, frame, clock):
                continue
            replaced.append(old.frame)
        changes[day] = frame
    winners = managed._merge(changes, replaced) if changes else {}
    proof = {i: d.values for i, d in previous.items()}
    for i, item in winners.items():
        proof[i] = table_content_sha256(item.to_arrow())
    return proof, sorted(winners), len(incoming)


def _capture(pins, path, sig):
    require(pins.setdefault(path, sig) == sig, "member changed across generations")


def _unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate key")
    return result


def _sealed(logical, raw, legacy):
    record = json.loads(raw, object_pairs_hook=_unique)
    require(
        type(record) is dict
        and record["contract"] == working.CONTRACT
        and record["logical_name"] == logical.name,
        "reference contract",
    )
    exact(record["source_sha256"])
    name = record["source_path"]
    pattern = (
        re.escape(working.DIRECTORY)
        + r"/[a-f0-9]{24}/"
        + re.escape(logical.name)
        + r"\.manifest\.json\.parts/generation_[a-f0-9]{64}\.json"
    )
    require(type(name) is str and re.fullmatch(pattern, name), "reference path")
    carried = record.get("preserved_legacy")
    if legacy is None:
        require(carried is None, "legacy binding")
    else:
        # The native writer refreshes device, inode and timestamps after
        # an identical restoration. Each reference is pinned separately.
        require(
            type(carried) is dict
            and carried["path"] == legacy["path"]
            and type(carried["bytes"]) is int
            and carried["bytes"] == legacy["bytes"]
            and carried["sha256"] == legacy["sha256"],
            "legacy binding",
        )
        stamp = carried["generation"]
        require(
            type(stamp) is list
            and len(stamp) == 5
            and all(type(value) is int for value in stamp)
            and stamp[2] == carried["bytes"],
            "legacy signature",
        )
    path = logical.parent / name
    require(
        path.resolve(strict=True) == path and path.is_file(), "redirected generation"
    )
    return path, record


def _identity(source, record, target, step, n):
    require(
        source.byte_sha256 == record["source_sha256"] and type(source.manifest) is dict,
        "manifest SHA",
    )
    tree = source.manifest
    ident = tree["source_identity"]
    require(
        closed._json(ident) == closed._json(record["source_identity"]),
        "reference identity",
    )
    days = ident["days"]
    require(
        type(days) is list
        and 0 < len(days) <= n // closed._DAY
        and all(type(day) is int and 1 <= day <= n // closed._DAY for day in days)
        and days == sorted(set(days))
        and len(days) == len(source.members),
        "days",
    )
    require(
        tree["contract"] == ROW_PARTS_CONTRACT
        and ident["contract"] == ident["working_layout"] == managed._LAYOUT
        and (ident["month"], ident["symbol"]) == (target.month, target.symbol)
        and type(ident["partition_rows"]) is int
        and ident["partition_rows"] == tree["partition_rows"] == closed._DAY
        and type(record["rows"]) is int
        and record["rows"] == source.rows == len(days) * closed._DAY
        and all(x["rows"] == closed._DAY for x in tree["members"]),
        "day layout",
    )
    if ident["base_sha256"] is not None:
        exact(ident["base_sha256"])
    exact(ident["days_sha256"])
    if step is not None:
        require(
            ident["base_sha256"] == step.base and ident["days_sha256"] == step.days,
            "transition identity",
        )
    return days


def _generation(logical, raw, legacy, target, step, previous, expected, pins, share):
    first, n = closed._period(target.month, target.symbol)
    path, record = _sealed(logical, raw, legacy)
    for side in (manifest_path(path), working.reference_path(path)):
        require(not side.exists() and not side.is_symlink(), "ambiguous generation")
        _capture(pins, side, None)
    decoded = 0
    remaining = _MONTH_BYTES
    state = {}
    with ParquetSource(path, verify_cache=False) as src:
        require(src.path == path, "generation changed")
        _capture(pins, path, src.before)
        days = _identity(src, record, target, step, n)
        if expected is not None:
            require(days == sorted(expected), "unexpected days")
        schema = src.schema.serialize().to_pybytes()
        for day, p, claim, sig in zip(
            days, src.members, src.manifest["members"], src.signatures, strict=True
        ):
            _capture(pins, p, sig)
            old = previous.get(day)
            # All members, including these, were independently hashed and
            # footer-checked above. Only the decoded day can be reused.
            if (
                share
                and old is not None
                and old.member == claim["sha256"]
                and old.schema == schema
            ):
                item = old
            else:
                table = _table(p, closed._DAY, remaining)
                restored._verify_day(table, claim)
                seen, item = _day(
                    pl.from_arrow(table, rechunk=False),
                    first,
                    n,
                    target.symbol,
                    claim["sha256"],
                    schema,
                )
                require(seen == day, "day position")
                del table
                decoded += 1
            require(item.values == claim["values_sha256"], "day value claim")
            require(
                expected is None or item.values == expected[day], "changed day values"
            )
            remaining -= item.charge
            require(remaining >= 0, "decoded month budget")
            state[day] = item
    return state, record["source_sha256"], decoded


def _ordered(state, n):
    require(
        sorted(state) == list(range(1, n // closed._DAY + 1)), "incomplete final month"
    )
    schema = sha256(
        closed._json([(k, str(t)) for k, t in state[1].frame.schema.items()])
    ).digest()
    result = sha256(b"spot_daily_rows_v1\0" + schema)
    for day in sorted(state):
        restored._add_day(result, state[day].frame)
    return result.hexdigest()


def verify_history(
    root,
    target,
    initial,
    updates,
    *,
    scope,
    expected_history,
    read_days,
    guard,
    share=True,
):
    """Replay one bounded monthly history in an already verified private tree.

    'initial' is independently retained reference bytes, or None on the
    first adoption of a retained flat file or the first creation. 'read_days'
    returns a complete approved batch for a unique attempt identifier.
    Without independent receipts a no-change retry is only compatible.
    The owner supplies the verified selection scope and retains the locks.
    This does not replace a complete tree check or the current-month read.
    """
    exact(expected_history)
    require(type(share) is bool and callable(read_days) and callable(guard), "options")
    require(
        history_digest(target, initial, updates, scope=scope) == expected_history,
        "history binding",
    )
    private = restored._private(root)

    def check():
        require(guard() is None, "owner guard")
        require(restored._private(root) == private, "private root changed")

    check()
    logical = target.path(root)
    first, n = closed._period(target.month, target.symbol)
    current, ref_sig, original = restored._control(logical, target)
    baseline = current.get("preserved_legacy")
    pins = {
        logical: original,
        working.reference_path(logical): ref_sig,
        manifest_path(logical): None,
    }
    prior = initial
    decoded = checked = generations = 0
    flat_days = 0
    if initial is not None:
        state, base, decoded = _generation(
            logical, initial, baseline, target, None, {}, None, pins, share
        )
        generations = 1
        checked = len(state)
        origin = "working"
    else:
        base = target.legacy
        origin = "empty" if base is None else "flat"
        state = (
            {} if base is None else _flat(logical, original, first, n, target.symbol)
        )
        flat_days = len(state)
    reports = []
    for step in updates:
        require(step.base == base, "incorrect base")
        check()
        proof, changed, total = _plan(state, read_days(step.attempt), step.days, target)
        create = prior is None or bool(changed)
        if create:
            require(prior != step.reference, "missing commit")
            state, next_sha, count = _generation(
                logical,
                step.reference,
                baseline,
                target,
                step,
                state,
                proof,
                pins,
                share,
            )
            require(next_sha != base, "same generation")
            generations += 1
            checked += len(state)
            decoded += count
            base = next_sha
            prior = step.reference
        else:
            require(prior == step.reference, "retry advanced")
        reports.append(
            dict(
                attempt=step.attempt,
                before=step.base,
                after=base,
                days_sha256=step.days,
                incoming=total,
                changed=changed,
                created=create,
                remaining=n // closed._DAY - len(state),
            )
        )
    require(base == target.manifest, "final manifest")
    require(_ordered(state, n) == target.ordered_values, "final ordered values")
    check()
    restored._stationary(pins.items())
    require(restored._private(root) == private, "private root changed")
    return dict(
        contract="stockagent.spot_month_history.v1",
        history=expected_history,
        scope=scope,
        origin=origin,
        updates=reports,
        target=asdict(target),
        flat_days=flat_days,
        generations=generations,
        members_verified=checked,
        members_decoded=decoded,
        decodes_reused=checked - decoded,
        final_rows=n,
        retry_execution_proved=False,
        upstream_authenticated=False,
        whole_tree_verified_here=False,
        deployment_approved=False,
        retirement_approved=False,
    )
