"""Bounded stdin projection auditor, independent of the trainer and telemetry transport.

Accept a {timing, curve} object or {folds: [object, ...]} from a trusted
same-run collector. Identity, provenance and file digests need external proof.
Only legacy complete maxima or the optional two-rank v1 extension are admitted.
Use python -I -S -B scripts/analyze_epoch_projection.py < paired.json.
A shorter window stays descriptive. Never infer accelerator utilization from MAX.
"""

from __future__ import annotations

import hashlib
import json
import math
import statistics
import sys

MAX_BYTES = 8 * 1024**2
MAX_ROWS = 3000
MAX_FOLDS = 32
PAIR = "rank_timing_v1"
WALL = "complete_epoch_wall_s_max_rank"
TRAIN = "complete_train_total_s_max_rank"
CORE = {
    "epoch",
    "timing_rank_count",
    "timing_synchronized",
    "train_batches",
    "train_total_s",
    "epoch_total_s",
    "epoch_wall_s_max_rank",
    "train_total_s_max_rank",
}
PRE = {"epoch_max_rank_s", "train_max_rank_s"}
EVAL = {"val_eval_s", "val_metrics_s", "test_curve_s", "epoch_parallel_eval_overlap_s"}
OTHER = {
    "fold_checkpoint_save_s",
    "group_checkpoint_save_s",
    "progress_update_s",
    "cuda_sync_s",
    "scalar_sync_s",
    "scheduler_s",
    "gc_s",
}
COUNTS = {
    "train_batches",
    "train_optimizer_steps",
    "dynamo_unique_graphs_epoch_delta",
    "train_loss_bt_runtime_fallback_calls",
    "train_loss_bt_stateful_compiled_runner_calls",
    "train_loss_bt_stateful_eager_runner_calls",
}
REGIONS = dict(
    fetch="fetch",
    transfer="transfer",
    batch_prepare="batch_prepare",
    model_forward="model_forward",
    loss="loss",
    grad="backward_autograd",
    step="step",
)
HOST = set(REGIONS.values()) | {
    "loss_bt_runner_call",
    "loss_bt_prep",
    "loss_bt_runtime",
}
EVENT = {"model_forward_cuda", "loss_cuda", "backward_autograd_cuda"}
MS = {f"train_{name}_ms_per_batch" for name in HOST | EVENT}
PAIR_KEYS = {
    "rank",
    "epoch",
    "epoch_wall_s",
    "train_total_s",
    "batches",
    "optimizer_steps",
} | {key + "_s" for key in REGIONS}


def check(ok, reason="invalid_value"):
    if not ok:
        raise ValueError(reason)


def uint(n, low=1, high=10**8):
    return type(n) is int and low <= n <= high


def bounded(n):
    return type(n) in (int, float) and 0 <= n <= 1e9 and math.isfinite(n)


def unique(entries):
    obj = dict(entries)
    check(len(obj) == len(entries), "duplicate_key")
    return obj


def encode(doc):
    return json.dumps(
        doc, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def envelope(value, *, workflow):
    required = {"count", "sha256", "values"}
    if workflow:
        required.add("fold")
    check(
        type(value) is dict
        and required <= value.keys() <= required | {"fold", "present", "current"},
        "envelope",
    )
    check(
        value.get("present", True) is True
        and uint(value.get("current", 1))
        and uint(value.get("fold", 1))
    )
    h = value["sha256"]
    check(
        type(h) is str and len(h) == 64 and all(c in "0123456789abcdef" for c in h),
        "sha256",
    )
    rows = value["values"]
    check(
        type(rows) is list
        and 0 < len(rows) <= MAX_ROWS
        and uint(value["count"], len(rows), MAX_ROWS),
        "length",
    )
    return rows


def within_region(duration, train):
    """Same process, same host clock. Never sum nested or overlapping regions."""
    return duration <= train or math.isclose(
        duration, train, rel_tol=1e-12, abs_tol=1e-12
    )


def completed(row):
    if type(row) is dict:
        fields = {"epoch", "schema_version", "timing_rank_count", WALL, TRAIN}
        check(fields <= row.keys() <= fields | {PAIR}, "workflow_schema")
        check(
            uint(row["schema_version"], 1, 1) and uint(row["timing_rank_count"], 2, 2),
            "workflow_topology",
        )
        row = [row["epoch"], row[WALL], row[TRAIN]] + (
            [row[PAIR]] if PAIR in row else []
        )
    check(type(row) is list and len(row) in (3, 4), "workflow_shape")
    epoch, wall, train = row[:3]
    check(
        uint(epoch) and bounded(wall) and bounded(train) and 0 < train <= wall <= 1e6,
        "workflow_clock",
    )
    ranks = None
    if len(row) == 4:
        ranks = row[3]
        check(type(ranks) is list and len(ranks) == 2, "rank_coverage")
        for index, worker in enumerate(ranks):
            check(type(worker) is dict and worker.keys() == PAIR_KEYS, "rank_keys")
            check(
                all(bounded(v) for v in worker.values())
                and uint(worker["rank"], index, index)
                and uint(worker["epoch"], epoch, epoch)
                and uint(worker["batches"], 0)
                and uint(worker["optimizer_steps"], 0),
                "rank_identity",
            )
            check(0 < worker["train_total_s"] <= worker["epoch_wall_s"], "rank_clock")
            check(
                all(
                    within_region(worker[name + "_s"], worker["train_total_s"])
                    for name in REGIONS
                ),
                "rank_stage_clock",
            )
        check(
            max(w["epoch_wall_s"] for w in ranks) == wall
            and max(w["train_total_s"] for w in ranks) == train,
            "rank_max",
        )
    return epoch, (wall, train, ranks)


def curve(row):
    check(
        type(row) is dict
        and CORE <= row.keys() <= CORE | PRE | EVAL | OTHER | COUNTS | MS,
        "curve_schema",
    )
    check(
        all(bounded(v) for v in row.values())
        and uint(row["epoch"])
        and uint(row["timing_rank_count"], 2, 2)
        and uint(row["timing_synchronized"], 0, 1)
        and all(uint(row[k], 0) for k in COUNTS & row.keys()),
        "curve_value",
    )
    check(
        0
        < row["train_total_s"]
        <= row["train_total_s_max_rank"]
        <= row["epoch_wall_s_max_rank"]
        <= 1e6
        and row["train_total_s"] <= row["epoch_total_s"] <= 1e6,
        "curve_clock",
    )
    # Direct perf_counter intervals share the writer's training clock. CUDA
    # events use a different clock. Backtest counters may include evaluation
    # when a producer has no training-only counters (epoch_timing.py).
    check(
        all(
            within_region(region(row, name), row["train_total_s"])
            for name in REGIONS.values()
            if f"train_{name}_ms_per_batch" in row
        ),
        "writer_stage_clock",
    )
    if PRE & row.keys():
        check(
            PRE <= row.keys()
            and row["train_max_rank_s"] == row["train_total_s_max_rank"]
            and max(row["epoch_wall_s_max_rank"], row["epoch_total_s"])
            <= row["epoch_max_rank_s"]
            <= 1e6,
            "pre_curve_max",
        )
    if row.get("epoch_parallel_eval_overlap_s", 0) > 0:
        check(
            EVAL <= row.keys()
            and row["epoch_parallel_eval_overlap_s"]
            == min(row["val_eval_s"] + row["val_metrics_s"], row["test_curve_s"]),
            "parallel_eval",
        )
    return row["epoch"], row


def sequence(doc, parser):
    rows = {}
    for raw in envelope(doc, workflow=parser is completed):
        epoch, item = parser(raw)
        check(
            not rows or epoch == next(reversed(rows)) + 1,
            "epoch_gap_duplicate_or_reversal",
        )
        rows[epoch] = item
    end = next(reversed(rows))
    check(doc["count"] <= end <= doc.get("current", end), "counter")
    return rows


def region(row, key):
    return row[f"train_{key}_ms_per_batch"] * max(1, row["train_batches"]) / 1000


def align(value, row):
    wall, train, ranks = value
    check(
        train == row["train_total_s_max_rank"]
        and max(
            row["epoch_total_s"],
            row["epoch_wall_s_max_rank"],
            row.get("epoch_max_rank_s", 0),
        )
        <= wall,
        "timing_mismatch",
    )
    if ranks is None:
        return
    writer = ranks[0]
    check(
        writer["train_total_s"] == row["train_total_s"]
        and writer["epoch_wall_s"] >= row["epoch_total_s"]
        and writer["batches"] == row["train_batches"]
        and writer["optimizer_steps"]
        == row.get("train_optimizer_steps", writer["optimizer_steps"]),
        "rank0_curve",
    )
    # A MAX higher than the later writer time can only have come from
    # the second rank, including when the optional pre-curve MAX is absent.
    earlier_max = row.get("epoch_max_rank_s", row["epoch_wall_s_max_rank"])
    if earlier_max > row["epoch_total_s"]:
        check(ranks[1]["epoch_wall_s"] >= earlier_max, "rank1_clock")
    for key, name in REGIONS.items():
        if f"train_{name}_ms_per_batch" in row:
            check(
                math.isclose(
                    writer[key + "_s"], region(row, name), rel_tol=1e-12, abs_tol=1e-12
                ),
                "rank0_stage",
            )


def stats(xs):
    data = sorted(xs)
    if not data:
        return None
    return dict(
        n=len(data),
        mean=round(statistics.fmean(data), 8),
        p50=round(statistics.median(data), 8),
        p95_nearest=round(data[(95 * len(data) - 1) // 100], 8),
    )


def summary(timing, ids):
    if not ids:
        return None
    wall, train, _ = zip(*(timing[i] for i in ids))
    return dict(
        first=ids[0],
        last=ids[-1],
        n=len(ids),
        complete_max_wall_s=stats(wall),
        complete_max_train_s=stats(train),
        sum_max_train_over_sum_max_wall=round(math.fsum(train) / math.fsum(wall), 8),
    )


def rank_evidence(pairs):
    if not pairs:
        return None
    result = {"n": len(pairs)}
    for i in (0, 1):
        result[f"rank{i}"] = {
            k: stats(pair[i][k] for pair in pairs)
            for k in sorted(PAIR_KEYS - {"epoch", "rank"})
        }
    for key in ("epoch_wall_s", "train_total_s"):
        gaps = [p[1][key] - p[0][key] for p in pairs]
        result[key] = dict(
            rank0_longer=sum(x < 0 for x in gaps),
            rank1_longer=sum(x > 0 for x in gaps),
            ties=gaps.count(0.0),
            absolute_difference_s=stats(map(abs, gaps)),
        )
    return result


def curve_evidence(rows):
    keys = rows[0].keys()
    host = {
        k: stats(region(row, k) for row in rows)
        for k in sorted(HOST)
        if f"train_{k}_ms_per_batch" in keys
    }
    events = {
        k: stats(region(row, k) for row in rows if region(row, k) > 0)
        for k in sorted(EVENT)
        if f"train_{k}_ms_per_batch" in keys
    }
    fields = {
        k: stats(row[k] for row in rows) for k in sorted(keys & (EVAL | OTHER | COUNTS))
    }
    return dict(
        n=len(rows),
        writer_host_regions_s=host,
        producer_fields=fields,
        writer_at_train_max_possible_ties=sum(
            r["train_total_s"] == r["train_total_s_max_rank"] for r in rows
        ),
        synchronized_rows=sum(r["timing_synchronized"] for r in rows),
        cuda_interval_status="positive_samples_only"
        if any(events.values())
        else "unmeasured",
        cuda_positive_intervals_s=events,
    )


def fold_report(item):
    check(type(item) is dict and item.keys() == {"timing", "curve"}, "projection_keys")
    w, c = item["timing"], item["curve"]
    timing = sequence(w, completed)
    curves = sequence(c, curve)
    check(c.get("fold", w["fold"]) == w["fold"], "fold_mismatch")
    if "current" in c and "current" in w:
        check(c["current"] == w["current"], "progress_mismatch")
    current = w.get("current", c.get("current"))
    tw, tc = next(reversed(timing)), next(reversed(curves))
    check(tc - tw in (0, 1) and (current is None or tc <= current), "unmatched_tail")
    start_w = tw + 1 - w["count"]
    start_c = tc + 1 - c["count"]
    check(start_w == start_c or max(start_w, start_c) <= 3, "incompatible_prefix")
    check(
        all(r.keys() == curves[tc].keys() for r in curves.values()),
        "inconsistent_fields",
    )
    ids = [i for i in timing if i in curves]
    check(ids, "no_overlap")
    for epoch in ids:
        align(timing[epoch], curves[epoch])
    steady = [i for i in ids if i >= 3]
    ranks = [timing[i][2] for i in steady if timing[i][2] is not None]
    return dict(
        fold=w["fold"],
        current=current,
        workflow_sha256=w["sha256"],
        curve_sha256=c["sha256"],
        coverage=dict(
            workflow_count=w["count"],
            curve_count=c["count"],
            workflow_provided=len(timing),
            curve_provided=len(curves),
            workflow_not_provided=w["count"] - len(timing),
            curve_not_provided=c["count"] - len(curves),
            aligned=len(ids),
            workflow_only=len(timing) - len(ids),
            curve_prefix_only=len(curves) - len(ids) - (tc - tw),
            pending_curve=tc if tc > tw else None,
            unconfirmed_after_last_complete=None if current is None else current - tw,
            warmup_excluded=[i for i in ids if i < 3],
            warmup_unavailable=[i for i in (1, 2) if i not in ids],
            steady_rows=len(steady),
            complete_recent_window=len(steady) >= 10
            and current is not None
            and current - tw <= 1,
            explicit_pair_rows=len(ranks),
            steady_max_only=len(steady) - len(ranks),
        ),
        steady=summary(timing, steady),
        recent=summary(timing, steady[-10:]),
        curve=curve_evidence([curves[i] for i in steady]) if steady else None,
        paired_rank_timing=rank_evidence(ranks),
    )


def analyze(projection):
    items = (
        projection["folds"]
        if type(projection) is dict and projection.keys() == {"folds"}
        else [projection]
    )
    check(type(items) is list and 0 < len(items) <= MAX_FOLDS, "fold_count")
    folds = [fold_report(item) for item in items]
    check(len({f["fold"] for f in folds}) == len(folds), "duplicate_fold")
    body = encode(projection)
    check(len(body) <= MAX_BYTES, "length")
    return dict(
        schema_version=2,
        scope="paired_epoch_projection",
        projection_sha256=hashlib.sha256(body).hexdigest(),
        folds=folds,
        limits=dict(
            aggregate="aligned_complete_epochs_3_plus_separate_folds",
            recent="last_ten_aligned_epochs_complete_only_if_current_known_and_at_most_one_ahead",
            wall_time_freshness_verified=False,
            individual_train_region_bounds=True,
            bounded_host_region_names=sorted(REGIONS.values()),
            confidence="descriptive_observations_only",
            source_and_job_identity="caller_verified_only",
            rank="only_explicit_pairs",
            wall_clock="complete_rank_max_before_last_collective_append_and_fold_flush",
            max_ratio="descriptive_different_ranks_possible_not_a_time_share",
            regions="host_elapsed_including_wait_and_possible_overlap",
            cpu_seconds="unmeasured",
            disk_io="unmeasured",
            cuda="positive_event_intervals_only_no_utilization_or_critical_path",
            eval_overlap="producer_estimate_not_measured_concurrency",
            subtraction_and_stage_shares=False,
            fold_acceptance=False,
            hardware_limit_established=False,
        ),
    )


def loads(raw):
    check(type(raw) is bytes and len(raw) <= MAX_BYTES, "length")
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    except (ValueError, RecursionError):
        raise ValueError("invalid_json_or_duplicate") from None


if __name__ == "__main__":
    try:
        check(len(sys.argv) == 1, "arguments")
        result = analyze(loads(sys.stdin.buffer.read(MAX_BYTES + 1)))
    except (ValueError, TypeError, IndexError, KeyError, OverflowError, RecursionError):
        print("Epoch projection rejected.", file=sys.stderr)
        raise SystemExit(2)
    sys.stdout.buffer.write(encode(result) + b"\n")
