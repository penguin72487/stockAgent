"""Optional, advisory retry pressure for one immutable metadata publication.

No file access, free-space sampling, scheduling, lease acquisition or admission.
The existing owner supplies a unique attempt, a binding SHA-256 over the stable
work/checkpoint, enrolled volume generation, boot, phase, backend and policy,
and a complete roster from one quiescent point BEFORE unwinding a real
MetadataWorkspaceCapacity. Drop the sample if the roster cannot be frozen.

A scratch index is a live, disposable workspace database whose allocation is
not already reserved. The durable checkpoint is never scratch. RAM indexes
need no file token. Arbitrary files, SQLite temp files, caches, retained copies
and other writers' leases are not inferred. st_blocks is observed allocation,
not a promise of reclaimed physical space or a forecast of peak demand.
"""

import re
import stat
from dataclasses import dataclass

_LIMIT = (1 << 63) - 1
_DELAYS = (300, 600, 1200, 2400, 3600)
_KEYS = frozenset(
    (
        "version",
        "attempt",
        "binding",
        "volume_dev",
        "observed_at",
        "until",
        "hard_growth",
        "extra_bytes",
    )
)


def _uint(value):
    return type(value) is int and 0 <= value <= _LIMIT


def _hex(value, width):
    return (
        type(value) is str
        and len(value) == width
        and re.fullmatch("[0-9a-f]+", value) is not None
    )


def identity(st):
    """Return a device/inode pair only for an identifiable regular file."""
    dev, ino = getattr(st, "st_dev", None), getattr(st, "st_ino", None)
    mode = getattr(st, "st_mode", None)
    if _uint(dev) and _uint(ino) and ino and _uint(mode) and stat.S_ISREG(mode):
        return dev, ino
    return None


@dataclass(frozen=True, slots=True)
class _Token:
    attempt: str
    key: tuple[int, int]
    attrs: tuple[int, int, int]
    storage: str


def _token(attempt, st, storage, links):
    key = identity(st)
    attrs = tuple(getattr(st, k, None) for k in ("st_uid", "st_gid", "st_mode"))
    count = getattr(st, "st_nlink", None)
    if (
        key is not None
        and _hex(attempt, 32)
        and all(map(_uint, attrs))
        and type(storage) is str
        and storage in ("scratch", "checkpoint", "reserved", "retained")
        and _uint(count)
        and count == links
    ):
        return _Token(attempt, key, attrs, storage)
    return None


def watch(attempt, opened_stat, *, storage="scratch"):
    """Register a pinned fd after the final open, including checkpoint replacement.

    Keep a non-I/O pin (Linux O_PATH) alive until unlink verification. Deregister
    on early close. A pin proves inode continuity, not SQLite ownership.
    """
    return _token(attempt, opened_stat, storage, 1)


def _stamp(st):
    return tuple(
        getattr(st, k, None)
        for k in ("st_blocks", "st_size", "st_mtime_ns", "st_ctime_ns")
    )


@dataclass(frozen=True, slots=True)
class _Observation:
    token: _Token
    stamp: tuple[int, int, int, int]


def observe(token, fd_stat, name_stat):
    """Match a fresh pinned fstat and a non-following path stat at failure."""
    if type(token) is not _Token:
        return None
    for st in (fd_stat, name_stat):
        if watch(token.attempt, st, storage=token.storage) != token or not all(
            map(_uint, _stamp(st))
        ):
            return None
    if _stamp(fd_stat) != _stamp(name_stat):
        return None
    return _Observation(token, _stamp(fd_stat))


@dataclass(frozen=True, slots=True)
class _Removed:
    token: _Token


def released(token, fd_stat):
    """Check the same pin after native cleanup; caller then closes the pin."""
    if (
        type(token) is _Token
        and _token(token.attempt, fd_stat, token.storage, 0) == token
    ):
        return _Removed(token)
    return None


@dataclass(frozen=True, slots=True)
class _Sample:
    binding: str
    attempt: str
    volume_dev: int
    observed_at: int
    hard_growth: int
    extra_bytes: int
    live: frozenset[_Token]


def on_failure(
    *,
    attempt,
    volume_dev,
    binding,
    indexes,
    failed,
    hard_growth,
    now,
    checkpoint_bytes=0,
):
    """Sample native pressure without changing its mandatory requested growth.

    failed is the failing open scratch token, or None only before creation.
    Supply the original checkpoint_bytes for a pre-copy checkpoint failure.
    Use the native owner's final hard_growth, including its one control charge.
    A failed observation (None) invalidates the sample; never filter it out.
    """
    if (
        not _hex(attempt, 32)
        or not _hex(binding, 64)
        or not all(map(_uint, (volume_dev, hard_growth, now, checkpoint_bytes)))
        or indexes is None
        or (failed is not None and type(failed) is not _Token)
    ):
        return None
    seen = {}
    for i, item in enumerate(indexes):
        if i >= 64 or type(item) is not _Observation:
            return None
        token = item.token
        if token.attempt != attempt or token.key[0] != volume_dev:
            return None
        if seen.setdefault(token.key, item) != item:
            return None
    sizes = {
        v.token: v.stamp[0] * 512 for v in seen.values() if v.token.storage == "scratch"
    }
    if checkpoint_bytes:
        # Mirror the owner's pre-copy guard solely to reject ambiguous input.
        if (
            failed is not None
            or hard_growth != (6 * checkpoint_bytes + 4) // 5 + 2**20 + 128 * 1024
        ):
            return None
    elif failed is None:
        if hard_growth != 4096:
            return None
    elif failed not in sizes or hard_growth != sizes[failed] + 4096:
        return None
    extra = sum(n for key, n in sizes.items() if key != failed)
    if not extra or not _uint(hard_growth + extra):
        return None
    return _Sample(
        binding, attempt, volume_dev, now, hard_growth, extra, frozenset(sizes)
    )


def _valid(advice):
    if (
        type(advice) is not dict
        or advice.keys() != _KEYS
        or not _hex(advice["attempt"], 32)
        or not _hex(advice["binding"], 64)
        or not all(_uint(advice[k]) for k in _KEYS - {"attempt", "binding"})
    ):
        return False
    return (
        advice["version"] == 1
        and advice["hard_growth"] >= 4096
        and advice["extra_bytes"] > 0
        and advice["extra_bytes"] % 512 == 0
        and _uint(advice["hard_growth"] + advice["extra_bytes"])
        and advice["until"] - advice["observed_at"] in _DELAYS
    )


def after_cleanup(sample, *, removed, now, previous=None):
    """Call only after successful native teardown and closing all owner pins.

    removed contains released() results for this sample. No live inode data
    leaves this layer. Only distinct real failures can increase a delay.
    """
    if (
        type(sample) is not _Sample
        or not _uint(now)
        or now < sample.observed_at
        or removed is None
    ):
        return None
    confirmed = set()
    for i, proof in enumerate(removed):
        if i >= 64 or type(proof) is not _Removed or proof.token not in sample.live:
            return None
        confirmed.add(proof.token)
    if confirmed != sample.live:
        return None
    delay = _DELAYS[0]
    if (
        _valid(previous)
        and previous["binding"] == sample.binding
        and previous["volume_dev"] == sample.volume_dev
    ):
        if (
            sample.attempt == previous["attempt"]
            or sample.observed_at < previous["observed_at"]
        ):
            return None
        delay = min(_DELAYS[-1], 2 * (previous["until"] - previous["observed_at"]))
    until = sample.observed_at + delay
    if not _uint(until) or now >= until:
        return None
    return dict(
        version=1,
        attempt=sample.attempt,
        binding=sample.binding,
        volume_dev=sample.volume_dev,
        observed_at=sample.observed_at,
        until=until,
        hard_growth=sample.hard_growth,
        extra_bytes=sample.extra_bytes,
    )


def next_attempt(
    advice,
    *,
    failed_attempt,
    binding,
    volume_dev,
    now,
    available,
    floor,
    reserved,
    hard_growth,
    hard_ready,
    ram_granted=False,
):
    """True requests a temporary delay only. False never authorizes a retry.

    Only supply advice recorded for this row's immediately preceding failed
    attempt. After all original gates and higher-priority work, use availability
    (min of native backing and guest), current floor and outstanding reservations
    counted once, excluding this request. Polling cannot move the deadline.
    """
    if (
        hard_ready is not True
        or ram_granted is not False
        or not _valid(advice)
        or not _hex(failed_attempt, 32)
        or failed_attempt != advice["attempt"]
        or not _hex(binding, 64)
        or binding != advice["binding"]
        or not all(
            map(_uint, (volume_dev, now, available, floor, reserved, hard_growth))
        )
        or volume_dev != advice["volume_dev"]
        or hard_growth != advice["hard_growth"]
        or not advice["observed_at"] <= now < advice["until"]
    ):
        return False
    required = floor + reserved + hard_growth
    return required <= available < required + advice["extra_bytes"]
