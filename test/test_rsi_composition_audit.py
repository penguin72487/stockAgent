"""Exercise the composition receipt verifier against a reduced, local research artifact."""

import hashlib
import json
import math

import pytest
from scripts import audit_rsi_composition as verifier


def statistics():
    return dict(
        cumulative_return=0.3, sharpe=1.1, sortino=1.3, max_drawdown=-0.21, turnover=0.4
    )


def test_improved_growth_without_protection_is_not_a_win():
    old = statistics()
    better = dict(old, cumulative_return=0.5, sharpe=1.2)
    assert all(verifier.screen(old, better).values())
    assert not verifier.screen(old, old)["growth"]
    assert not verifier.screen(old, old)["sharpe"]
    assert not verifier.screen(old, dict(better, max_drawdown=-0.22))["drawdown"]
    assert not verifier.screen(old, dict(better, turnover=0.5))["turnover"]
    with pytest.raises(ValueError):
        verifier.screen(old, dict(better, turnover=math.nan))


def pin(path, data):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_bytes(data)
    return dict(path=str(path), sha256=hashlib.sha256(data).hexdigest())


@pytest.fixture()
def study(tmp_path):
    years = list(range(2011, 2025))
    home = tmp_path / "fold_14"
    train = tmp_path / ("train_" + "-".join(map(str, years)))
    rows = [
        dict(
            epoch=i,
            train_loss=0.3,
            val_mean=i * 0.5,
            no_improve=i - 1,
            train_grad_norm_before_clip_mean=1.3,
            train_zero_grad_batches=0,
            train_grad_norm_observations=1,
        )
        for i in range(1, 4)
    ]
    times = [
        dict(epoch=i, timing_rank_count=2, complete_epoch_wall_s_max_rank=1.0)
        for i in range(1, 4)
    ]
    curve = pin(
        train / "epoch_curve.jsonl", ("\n".join(map(json.dumps, rows))).encode()
    )
    timer = pin(
        train / "epoch_workflow_timing.jsonl",
        ("\n".join(map(json.dumps, times))).encode(),
    )
    model = pin(home / "checkpoint_best.pt", b"test")
    metrics = dict(
        train_years=years,
        val_years=[2025],
        best_val_loss=0.5,
        fold_id=14,
        val_metrics=statistics(),
        test_metrics={"sharpe": "unused"},
    )
    evidence = pin(home / "metrics.json", json.dumps(metrics).encode())
    workflow = dict(
        epochs=3,
        ranks=2,
        last_improvement_epoch=1,
        complete_fold_s=4.0,
        curve=curve,
        timer=timer,
    )
    (tmp_path / "workflow.json").write_text(json.dumps(workflow))
    cfg = dict(fold={"0845": 14}, epochs=10, patience=2, budget=dict(world_size=2))
    job = dict(
        position=211,
        state="complete",
        fold=14,
        curve=curve,
        model=model,
        metrics=evidence,
    )
    return (
        tmp_path,
        job,
        cfg,
        "0845",
        dict(evidence=evidence, model=model, values=statistics()),
    )


def test_validation_only_and_fail_closed_on_drift(study):
    root, job, cfg, clock, entry = study
    row, ts = verifier.inspect_fold(*study)
    assert row["metrics"] == statistics() and len(ts) == 3 and "test_metrics" not in row
    cfg["patience"] = 3
    with pytest.raises(ValueError, match="stop mismatch"):
        verifier.inspect_fold(*study)
    cfg["patience"] = 2
    (root / "fold_14" / "checkpoint_best.pt").write_bytes(b"altered")
    with pytest.raises(ValueError, match="receipt changed"):
        verifier.inspect_fold(*study)


def test_reject_different_calendar_even_with_correct_hash(study):
    root, job, _, _, entry = study
    path = root / "fold_14" / "metrics.json"
    metrics = json.loads(path.read_bytes())
    metrics["val_years"] = [2026]
    job["metrics"] = entry["evidence"] = pin(path, json.dumps(metrics).encode())
    with pytest.raises(ValueError, match="calendar"):
        verifier.inspect_fold(*study)


def test_wrong_study_cannot_redefine_authority(tmp_path):
    p = tmp_path / "requested.json"
    p.write_text('{"paper_admission":true}')
    with pytest.raises(ValueError, match="unreviewed request"):
        verifier.audit(tmp_path, p)
