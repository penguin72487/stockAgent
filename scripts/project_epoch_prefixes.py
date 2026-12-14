"""Source-side helper for explicitly approved, pinned epoch prefixes.

This library opens no paths or connections. The trusted caller supplies the
approved analyze_epoch_projection module, independent same-run authorization
and two distinct blocking binary readers ending exactly after the selected LF.
Only their validated, allowlisted projection or its report can be returned.
No new analyzer arguments or input formats. Keep source bytes on the producer.
"""

from collections import deque
from hashlib import sha256
import json
import math
import re
from typing import BinaryIO

# Bytes include the trailing LF. v1 preserves the previous bridge caps and
# its analyzer's per-line length check (8 MiB without LF). No auto-upgrade.
V1 = "epoch-prefix-v1"
V2 = "epoch-prefix-v2"
# (total bytes, line bytes), in workflow / curve order.
LIMITS = {
    V1: ((2 << 20, 2 << 20), (24 << 20, (8 << 20) + 1)),
    V2: ((4 << 20, 2048), (48 << 20, 32768)),
}
MAX_ROWS = 3000
TAIL = 120
# SHA-256 of the sorted 37 approved ASCII curve keys, separated by LF.
# Reject a renamed key even if an analyzer update leaves the count unchanged.
_CURVE_SCHEMA_SHA256 = (
    "bce42286a84a8d4ec2f52d3114323280755f2623388f874878249efcfd4b9dd4"
)
_NAMES = ("timing", "curve")


def _require(ok, code):
    if not ok:
        raise ValueError(code)


def _invalid(_):
    raise ValueError("non-finite JSON")


def _finite(raw):
    result = float(raw)
    _require(math.isfinite(result), "non-finite JSON")
    return result


def _decode(audit, version, body):
    if version == V1:
        return audit.loads(body)
    # Reject non-standard numbers even if buried in an unselected field.
    return json.loads(
        body.decode("utf8"),
        object_pairs_hook=audit.unique,
        parse_constant=_invalid,
        parse_float=_finite,
    )


def _caps(expected, fold, current):
    _require(
        type(expected) is dict
        and expected.keys() == {"contract", "fold", "current", "timing", "curve"},
        "header",
    )
    version = expected["contract"]
    _require(type(version) is str and version in LIMITS, "contract")
    for key, n in (("fold", fold), ("current", current)):
        _require(
            type(n) is int
            and 1 <= n <= 10**8
            and type(expected[key]) is int
            and expected[key] == n,
            "scope",
        )
    count = None
    fields = []
    for name, (total, width) in zip(_NAMES, LIMITS[version], strict=True):
        pin = expected[name]
        _require(
            type(pin) is dict and pin.keys() == {"bytes", "count", "sha256"}, "pin"
        )
        n, length, checksum = pin["count"], pin["bytes"], pin["sha256"]
        _require(
            type(n) is int
            and 1 <= n <= min(MAX_ROWS, current)
            and (count is None or count == n),
            "count",
        )
        _require(type(length) is int and n <= length <= min(total, n * width), "budget")
        _require(
            type(checksum) is str and re.fullmatch("[0-9a-f]{64}", checksum), "sha"
        )
        fields.append((length, width, checksum))
        count = n
    # Freeze scalar pins before any input I/O.
    return version, count, fields


class _Read:
    def __init__(self, stream, pin):
        self.stream = stream
        self.remaining, self.width, self.expected = pin
        self.h = sha256()

    def line(self, audit, version):
        budget = min(self.width, self.remaining)
        raw = self.stream.readline(budget + 1)
        _require(
            type(raw) is bytes
            and 1 < len(raw) <= budget
            and raw.endswith(b"\n")
            and raw.count(b"\n") == 1,
            "frame",
        )
        self.remaining -= len(raw)
        self.h.update(raw)
        obj = _decode(audit, version, raw[:-1])
        _require(type(obj) is dict, "native row")
        return obj

    def finish(self):
        extra = self.stream.read(1)
        _require(type(extra) is bytes and extra == b"" and self.remaining == 0, "end")
        _require(self.h.hexdigest() == self.expected, "digest")


def _project(workflow, curve, *, audit, fold, current, expected_prefixes):
    version, count, pins = _caps(expected_prefixes, fold, current)
    _require(workflow is not curve, "aliased streams")
    _require(audit.MAX_ROWS == MAX_ROWS and audit.MAX_BYTES == 8 << 20, "reader ABI")
    # Historical fixed 37-key whitelist. No user-provided filter can omit
    # a recorded stage or widen the output to arbitrary metadata.
    allowed = (
        audit.CORE | audit.PRE | audit.EVAL | audit.OTHER | audit.COUNTS | audit.MS
    ) - {"gc_s", "scheduler_s"}
    _require(
        len(allowed) == 37
        and sha256("\n".join(sorted(allowed)).encode("ascii")).hexdigest()
        == _CURVE_SCHEMA_SHA256,
        "reader ABI",
    )
    w = _Read(workflow, pins[0])
    c = _Read(curve, pins[1])
    timing, curves = deque(maxlen=TAIL), deque(maxlen=TAIL)
    keys = None
    for epoch in range(1, count + 1):
        e, measured = audit.completed(w.line(audit, version))
        _require(e == epoch, "workflow sequence")
        wall, train, pair = measured
        native = c.line(audit, version)
        row = {k: native[k] for k in allowed if k in native and native[k] is not None}
        del native
        i, _ = audit.curve(row)
        _require(i == epoch, "curve sequence")
        if keys is None:
            keys = frozenset(row)
        _require(keys == row.keys(), "curve fields")
        audit.align(measured, row)
        timing.append([e, wall, train] if pair is None else [e, wall, train, pair])
        curves.append(row)
    w.finish()
    c.finish()
    result = {
        name: dict(
            fold=fold,
            current=current,
            count=count,
            sha256=src.expected,
            values=list(rows),
        )
        for name, src, rows in (("timing", w, timing), ("curve", c, curves))
    }
    return result, audit.analyze(result)


def _checked(workflow, curve, audit, fold, current, expected_prefixes):
    try:
        return _project(
            workflow,
            curve,
            audit=audit,
            fold=fold,
            current=current,
            expected_prefixes=expected_prefixes,
        )
    except Exception:
        # Reader exceptions can carry unselected fields or private source paths.
        # Raise outside this handler to discard the original exception context.
        pass
    raise ValueError("epoch prefixes rejected")


def project_streams(
    workflow: BinaryIO,
    curve: BinaryIO,
    *,
    fold: int,
    current: int,
    expected_prefixes: dict,
    audit,
) -> dict:
    """Return the bounded projection only after both prefixes and report validate.

    The caller retains the readers. The trusted pin must specify the exact
    contract (V1 or V2); no fallback or size-based contract inference.
    """
    projection, _ = _checked(workflow, curve, audit, fold, current, expected_prefixes)
    return projection


def analyze_streams(
    workflow: BinaryIO,
    curve: BinaryIO,
    *,
    fold: int,
    current: int,
    expected_prefixes: dict,
    audit,
) -> dict:
    """Return the existing analyzer report in one pass over the approved pair."""
    _, report = _checked(workflow, curve, audit, fold, current, expected_prefixes)
    return report
