"""Measure sparse CSR rebuilds from one trainer.log stream. No model or device imports.

Read a bounded log on stdin. Only complete, canonical message lines count.
The optional host-cache replay treats the observed upload order as one
empty LRU per training group. Unlabeled worker streams may be interleaved.
Replay is a sensitivity calculation. It cannot identify per-rank hits.
Pin the actual payload column type from an independent producer when the
log is ambiguous. Partial replay across damaged or ambiguous messages
requires explicit opt-in.
"""

from __future__ import annotations

from collections import Counter, OrderedDict
import argparse
import hashlib
import json
import re
import sys


CONTRACT = b"full_schema_csr_affine_stable_date_view_gpu_resident_v3"
PREFIX = b"[sparse-source]"
MAX_LINE = 1024 * 1024
MAX_INPUT = 512 * 1024**2
MAX_BLOCKS = 65536
MAX_GROUPS = 1024
ROW = re.compile(
    rb"\[sparse-source\] dates=(\d{1,8}):(\d{1,8}) nnz=(\d{1,12}) "
    rb"origin=(verified_disk|verified_host|source_build) logical_cells=(\d{1,16}) "
    rb"resident_bytes=(\d{1,16}) payload_bytes=(\d{1,16}) contract=" + CONTRACT
)
INTERIM = re.compile(
    rb"\[Fold \d{1,10}\] best val improved at epoch \d{1,10}; writing full fold artifacts from current checkpoint"
)
GROUP = re.compile(
    rb"\[Train (\[\d{4}(?:, \d{4}){0,63}\])"
    rb"(?:\] (folds=\d+ pending=\d+|validation interval=\d+ epoch\(s\)|"
    rb"(?:early stop|optimizer stop) at epoch \d+)| fold \d+ (?:best-val|final-test)\])"
)


def check(value):
    if not value:
        raise ValueError("inconsistent sparse source trace")


def weight(start, stop, nnz, symbols, features):
    """CSR row offsets and per-row zero are FP32/int32. Only column IDs can narrow."""
    check(
        0 <= start < stop
        and 0 <= nnz <= min((stop - start) * symbols * features, 2**31 - 1)
    )
    rows = (stop - start) * symbols
    normal = rows * 8 + 4 + nnz * 8
    return normal, normal - (2 * nnz if features <= 2**15 else 0)


class Window:
    """Cache occupancy counts payload bytes. Allocator and transfer peaks are separate."""

    def __init__(self, budget):
        self.budget = budget
        self.known = {}
        self.origins = Counter()
        self.resident = OrderedDict()
        self.maximum = self.uploaded = self.used = self.peak = 0
        self.hits = self.misses = self.skips = self.evictions = 0

    def add(self, block, normal, compact, origin, payload, resident):
        check(self.known.setdefault(block, (normal, compact)) == (normal, compact))
        self.origins[origin] += 1
        self.maximum = max(self.maximum, resident)
        self.uploaded += payload
        if self.budget is None:
            return
        if block in self.resident:
            self.hits += 1
            self.resident.move_to_end(block)
            return
        self.misses += 1
        if compact > self.budget:
            self.skips += 1
            return
        while self.used + compact > self.budget:
            self.used -= self.resident.popitem(last=False)[1]
            self.evictions += 1
        self.resident[block] = compact
        self.used += compact
        self.peak = max(self.used, self.peak)

    def report(self):
        result = dict(
            uploads=sum(self.origins.values()),
            origins=dict(self.origins),
            payload_bytes=self.uploaded,
            max_resident_bytes=self.maximum,
            distinct_blocks=len(self.known),
            int32_bytes=sum(pair[0] for pair in self.known.values()),
            compact_bytes=sum(pair[1] for pair in self.known.values()),
        )
        if self.budget is not None:
            result["merged_stream_lru"] = dict(
                budget_bytes=self.budget,
                hits=self.hits,
                misses=self.misses,
                peak_bytes=self.peak,
                skips=self.skips,
                evictions=self.evictions,
            )
        return result


def shapes(days, nnz, logical, payload, resident, columns):
    """Invert the transfer format. Rows include one zero value per symbol/date.

    Logical cell count constrains only the product of symbols and features.
    The device uses 32-bit indices even for compact host payloads.
    """
    possible = set()
    for mode, cost in (("int16", 6), ("int32", 8)):
        if columns not in ("auto", mode):
            continue
        symbol_count, residue = divmod(payload - 4 - cost * nnz, 8 * days)
        if residue or not 1 <= symbol_count <= 10**7:
            continue
        rows = symbol_count * days
        width, remainder = divmod(logical, rows)
        if remainder or not 1 <= width <= 10**7:
            continue
        if mode == "int16" and width > 2**15:
            continue
        if resident >= rows * 8 + 4 + nnz * 8:
            possible.add((symbol_count, width))
    return possible


def analyze(
    stream,
    *,
    symbols,
    features,
    workers,
    host_bytes=None,
    payload_columns="auto",
    partial_replay=False,
):
    check(all(type(n) is int and 0 < n <= 10**7 for n in (symbols, features)))
    check(type(workers) is int and 1 <= workers <= 1024)
    check(host_bytes is None or (type(host_bytes) is int and 0 <= host_bytes < 2**63))
    check(
        payload_columns in ("auto", "int16", "int32") and type(partial_replay) is bool
    )
    total = Window(None)
    windows = []
    current = years = candidates = None
    notices = interim = omitted = 0
    boundary_uncertain = False
    incomplete = unknown = invalid_lines = position = 0
    digest = hashlib.sha256()

    def finish(reason):
        nonlocal current, omitted, interim, boundary_uncertain
        summary = current.report()
        # A mid-epoch best-validation artifact may emit the very same
        # final-test label as an actual final report. It cannot prove a
        # completed training group. Never bridge a missing upload silently.
        partial = bool(interim or omitted or boundary_uncertain)
        summary.update(
            end_reason=reason,
            boundary_uncertain=boundary_uncertain,
            omitted_markers=omitted,
            interim_artifact_notices=interim,
            replay_partial=partial,
        )
        if partial and not partial_replay:
            summary.pop("merged_stream_lru", None)
        windows.append(summary)
        current = None
        interim = omitted = 0
        boundary_uncertain = False

    while True:
        raw = stream.readline(MAX_LINE + 1)
        if not raw:
            break
        position += len(raw)
        check(position <= MAX_INPUT and len(raw) <= MAX_LINE)
        digest.update(raw)
        if not raw.endswith(b"\n"):
            incomplete += 1
            if current is not None:
                omitted += raw.count(PREFIX)
            break
        line = raw.rstrip(b"\r\n")
        if b"best val improved at epoch" in line:
            count = len(INTERIM.findall(line))
            notices += count
            if current is not None:
                interim += count
        # A phase marker sharing a damaged row can affect either side
        # of the boundary. Count sparse markers globally only once.
        mixed = PREFIX in line and b"[Train [" in line
        markers = GROUP.finditer(line) if b"[Train [" in line else ()
        for marker in markers:
            if mixed and current is not None:
                boundary_uncertain = True
            key, event = marker.groups()
            if event and event.startswith(b"validation interval="):
                # Two ranks may repeat the same boundary.
                if current is not None and key == years:
                    continue
                if current is not None:
                    finish("next_interval")
                check(len(windows) < MAX_GROUPS)
                current = Window(host_bytes)
                boundary_uncertain = mixed
                years = key
            elif current is not None:
                if event and event.startswith(b"folds="):
                    finish("next_group")
                else:
                    check(key == years)
                    finish("stop" if event else "report")
        if PREFIX not in line:
            continue
        match = ROW.fullmatch(line)
        if not match:
            invalid_lines += 1
            unknown += line.count(PREFIX)
            if current is not None:
                omitted += line.count(PREFIX)
            continue
        a, b, count, origin, logical, resident, payload = match.groups()
        a, b, count, logical, resident, payload = map(
            int, (a, b, count, logical, resident, payload)
        )
        check(logical == (b - a) * symbols * features)
        normal, compact = weight(a, b, count, symbols, features)
        observed_shapes = shapes(
            b - a, count, logical, payload, resident, payload_columns
        )
        check((symbols, features) in observed_shapes)
        if candidates is None:
            candidates = observed_shapes
        elif len(candidates) > 1:
            candidates.intersection_update(observed_shapes)
        key = (a, b)
        check(key in total.known or len(total.known) < MAX_BLOCKS)
        args = (key, normal, compact, origin.decode("ascii"), payload, resident)
        total.add(*args)
        if current is not None:
            current.add(*args)
    check(total.known and candidates == {(symbols, features)})
    blocks = sorted(total.known)
    check(all(x[1] <= y[0] for x, y in zip(blocks, blocks[1:])))
    all_rows = total.report()
    if current is not None:
        finish("end_of_input")
    return dict(
        schema_version=2,
        payload_columns=payload_columns,
        interim_artifact_notices=notices,
        source_contract=CONTRACT.decode(),
        sha256=digest.hexdigest(),
        input_bytes=position,
        noncanonical_sparse_lines=invalid_lines,
        noncanonical_sparse_markers=unknown,
        incomplete_tail=bool(incomplete),
        symbols=symbols,
        features=features,
        compact_int16_possible=features <= 2**15,
        observed=all_rows,
        training_windows=windows,
        outside_windows=all_rows["uploads"] - sum(w["uploads"] for w in windows),
        one_copy_each_worker=dict(
            workers=workers,
            observed_union_payload_bytes=all_rows["compact_bytes"] * workers,
            modeled_budget_bytes=host_bytes * workers
            if host_bytes is not None
            else None,
        ),
        limits=dict(
            basis="observed_device_misses_only",
            phases="validation_interval_to_stop_or_report",
            complete_phase_coverage=False,
            partial_replay_requested=partial_replay,
            dimensions="caller_supplied_checked_against_log_and_declared_transfer_abi",
            replay="merged_worker_sequence_one_empty_compact_host_cache_per_window",
            includes_all_blocks=False,
            per_worker_order_verified=False,
            hit_rate_measured=False,
            peak_allocation_measured=False,
            physical_io_measured=False,
            source_provenance_verified=False,
            performance_gain_measured=False,
            deployment_authorized=False,
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--symbols", required=True, type=int)
    parser.add_argument("--features", required=True, type=int)
    parser.add_argument("--workers", required=True, type=int)
    parser.add_argument(
        "--host-bytes",
        type=int,
        help="Optional logical CSR budget per worker for replay",
    )
    parser.add_argument(
        "--payload-columns",
        choices=("auto", "int16", "int32"),
        default="auto",
        help="Observed transfer format. Only pin when verified independently.",
    )
    parser.add_argument(
        "--partial-replay",
        action="store_true",
        help="Show sensitivity on the remaining canonical rows of incomplete windows.",
    )
    args = parser.parse_args()
    try:
        report = analyze(sys.stdin.buffer, **vars(args))
    except (OSError, TypeError, ValueError):
        parser.exit(2, "Invalid sparse log or ambiguous dimensions.\n")
    print(json.dumps(report, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
