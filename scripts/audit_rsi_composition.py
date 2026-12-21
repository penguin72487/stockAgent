"""Independently verify completed composition folds without authorizing a paper switch."""

import argparse
from hashlib import sha256
import json
import math
from pathlib import Path
import statistics

SPEC = "6b6cd62177fb4a30404803129344284f6358d350e330b9b51da4b1031e3f5334"
FIELDS = ("cumulative_return", "sharpe", "sortino", "max_drawdown", "turnover")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def checked(ref, expected):
    require(
        Path(ref["path"]) == expected and not expected.is_symlink(),
        "owner path mismatch",
    )
    raw = expected.read_bytes()
    require(sha256(raw).hexdigest() == ref["sha256"], "owner receipt changed")
    return raw


def screen(old, new):
    require(
        all(
            type(x[k]) in (float, int) and math.isfinite(x[k])
            for x in (old, new)
            for k in FIELDS
        ),
        "invalid validation statistic",
    )
    return dict(
        growth=new["cumulative_return"] > old["cumulative_return"],
        sharpe=new["sharpe"] > old["sharpe"],
        sortino=new["sortino"] >= old["sortino"],
        drawdown=abs(new["max_drawdown"]) <= abs(old["max_drawdown"]),
        turnover=new["turnover"] <= old["turnover"],
    )


def inspect_fold(root, job, cfg, clock, expected):
    fold = cfg["fold"][clock]
    years = list(range(2015 if clock == "cash0900" else 2011, 2025))
    require(job["state"] == "complete" and job["fold"] == fold, "incomplete fold")
    trained = root / ("train_" + "-".join(map(str, years)))
    stored = root / f"fold_{fold}"
    info = json.loads((root / "workflow.json").read_bytes())
    require(
        info["curve"] == job["curve"]
        and info["ranks"] == cfg["budget"]["world_size"] == 2,
        "run identity",
    )
    require(
        job["model"] == expected["model"] and job["metrics"] == expected["evidence"],
        "comparison identity",
    )
    checked(job["model"], stored / "checkpoint_best.pt")
    metrics = json.loads(checked(job["metrics"], stored / "metrics.json"))
    require(
        metrics["fold_id"] == fold
        and metrics["train_years"] == years
        and metrics["val_years"] == [2025],
        "unexpected selection calendar",
    )
    values = {key: metrics["val_metrics"][key] for key in FIELDS}
    require(values == expected["values"], "owner comparison disagrees")
    epochs = [
        json.loads(line)
        for line in checked(job["curve"], trained / "epoch_curve.jsonl").splitlines()
    ]
    timers = [
        json.loads(line)
        for line in checked(
            info["timer"], trained / "epoch_workflow_timing.jsonl"
        ).splitlines()
    ]
    n = info["epochs"]
    require(
        2 < n <= cfg["epochs"]
        and [e["epoch"] for e in epochs]
        == [t["epoch"] for t in timers]
        == list(range(1, n + 1)),
        "missing or duplicate epoch",
    )
    require(
        all(
            t["timing_rank_count"] == 2
            and 0 < t["complete_epoch_wall_s_max_rank"] < math.inf
            for t in timers
        ),
        "missing rank or timer",
    )
    require(
        all(
            math.isfinite(e[k])
            for e in epochs
            for k in ("train_loss", "val_mean", "train_grad_norm_before_clip_mean")
        ),
        "nonfinite loss or gradient",
    )
    best = info["last_improvement_epoch"]
    require(
        1 <= best <= n
        and epochs[best - 1]["val_mean"]
        == metrics["best_val_loss"]
        == min(e["val_mean"] for e in epochs),
        "selected checkpoint does not match validation",
    )
    require(
        epochs[-1]["no_improve"] == n - best
        and n - best <= cfg["patience"]
        and (n == cfg["epochs"] or n - best == cfg["patience"])
        and all(e["no_improve"] < cfg["patience"] for e in epochs[:-1]),
        "early stop mismatch",
    )
    return dict(
        position=job["position"],
        epochs=n,
        selected=best,
        metrics=values,
        zero_grad_batches=sum(e["train_zero_grad_batches"] for e in epochs),
        observations=sum(e["train_grad_norm_observations"] for e in epochs),
        wall_s=info["complete_fold_s"],
        checkpoint=job["model"],
        curve=job["curve"],
        metrics_receipt=job["metrics"],
        timer=info["timer"],
    ), [x["complete_epoch_wall_s_max_rank"] for x in timers]


def audit(repo, request):
    raw = request.read_bytes()
    require(sha256(raw).hexdigest() == SPEC, "unreviewed request")
    cfg = json.loads(raw)
    root = repo.resolve() / "artifacts" / "markets"
    old = root / cfg["previous_completed"]
    new = root / cfg["id"]
    readers = (
        old / "queue-progress.json",
        new / "queue-progress.json",
        new / "validation-comparison.json",
    )
    buf = [p.read_bytes() for p in readers]
    prev, now, comparison = map(json.loads, buf)
    require(
        prev["request_sha256"] == cfg["predecessor_digest"]
        and now["request_sha256"] == SPEC
        and comparison["request"]["sha256"] == SPEC
        and comparison["uses_test_for_selection"] is False
        and comparison["promotion"] is False
        and comparison["sample"] == "2025 reused validation",
        "calendar or authority drift",
    )
    order = cfg["order"]
    require(
        now["case_order"] == order
        and set(now["jobs"]) == set(order)
        and prev["case_order"] == [cfg["baselines"][k.split("/")[0]] for k in order],
        "queue changed",
    )
    done, pending = {}, {}
    for j, (key, number) in enumerate(zip(order, cfg["generations"], strict=True)):
        clock = key.split("/")[0]
        prior = cfg["baselines"][clock]
        a, b = prev["jobs"][prior], now["jobs"][key]
        require(
            a["position"] == 201 + j
            and b["position"] == number
            and b["fold"] == cfg["fold"][clock],
            "position changed",
        )
        if b["state"] != "complete":
            pending[clock] = dict(position=number, state=b["state"])
            continue
        require(not pending, "completion out of order")
        entry = comparison["cases"][clock]
        control, ct = inspect_fold(old / prior, a, cfg, clock, entry["baseline"])
        candidate, tt = inspect_fold(new / key, b, cfg, clock, entry["composition"])
        checks = screen(control["metrics"], candidate["metrics"])
        require(
            all(checks.values()) is entry["passes_exploratory_screen"],
            "incorrect screen",
        )
        n = min(len(ct), len(tt))
        done[clock] = dict(
            control=control,
            candidate=candidate,
            checks=checks,
            fails=[k for k, v in checks.items() if not v],
            same_epochs=n,
            paired_warm_median_s=[statistics.median(t[2:n]) for t in (ct, tt)],
        )
    require(
        set(comparison["cases"]) == set(done)
        and all(p.read_bytes() == b for p, b in zip(readers, buf, strict=True)),
        "publication changed or incomplete during verification",
    )
    return dict(
        scope="2025 reused validation only",
        request_sha256=SPEC,
        complete=done,
        remaining=pending,
        verified_by=sha256(Path(__file__).read_bytes()).hexdigest(),
        owner_hashes=[sha256(b).hexdigest() for b in buf],
        needs_independent_forward_evidence=True,
        paper_admission=False,
        orders=False,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--request",
        type=Path,
        default=Path("configs/research/tw_rsi_composition_20261221.json"),
    )
    args = parser.parse_args()
    print(json.dumps(audit(Path.cwd(), args.request), sort_keys=True, allow_nan=False))
