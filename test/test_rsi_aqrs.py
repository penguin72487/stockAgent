"""Offline checks for the bounded RSI protocol. No GPU, broker, or external service."""

import copy
import json
from pathlib import Path

import numpy as np
import pytest

from stockagent.live import training_monitor as monitor
from scripts.rsi_cycle import next_spec
from stockagent.research.rsi import engine as e, oracle, worker


def test_new_cycle_inherits_reviewed_genome_and_only_a_bounded_grant():
    spec = e.pinned()
    candidate = {**spec["policy"]["baseline"], "kernel": "rolling", "reuse": True}
    review = dict(champion=candidate, accepted=True)
    head = e.sha(candidate)
    prior = dict(
        head=head,
        contract=e.sha(spec),
        releases=[dict(method=head, review=e.sha(review))],
    )

    def build(name, cap):
        return next_spec(spec, prior, review, "initial", name, 1, cap)

    p = build("next", 29)["policy"]
    assert p["baseline"] == candidate and p["budget"]["launches"] == 29
    assert p["accept"] == spec["policy"]["accept"] and p["budget"]["remote_gpu_s"] == 0
    for case, cap in (("initial", 29), ("../unsafe", 29), ("next", 28), ("next", 91)):
        with pytest.raises(ValueError):
            build(case, cap)
    prior["head"] = "not-approved"
    with pytest.raises(ValueError):
        build("next", 29)


def test_operator_hold_expires_on_restart(tmp_path, monkeypatch):
    root = tmp_path / monitor.WALK_FORWARD_APPEND_STUDY
    root.mkdir(parents=True)
    key = "0845/calendar_append_stress_growth"
    q = {"jobs": {key: dict(closed_fit=True, state="running")}, "current": key}
    queue = root / "queue-progress.json"
    queue.write_text('{"state":"trainer_running"}')
    target = (
        tmp_path
        / monitor.scheduled_artifact_root(key, "walk_forward_append", q)
        / "progress.json"
    )
    target.parent.mkdir(parents=True)
    old = dict(
        state="failed", failure=dict(message="143"), updated_at="then", fold=dict(id=10)
    )
    target.write_text(json.dumps(old))
    assert monitor._apply_research_pause(tmp_path, q) == q
    marker = tmp_path / "artifacts/operations/rsi-aqrs-20261221/pause.json"
    marker.parent.mkdir(parents=True)
    marker.write_bytes(b"wrong")
    assert monitor._apply_research_pause(tmp_path, q) == q
    hold = dict(case=key, queue_sha=e.file_sha(queue), run_update="then", fold=10)
    marker.write_text(json.dumps(hold))
    real = monitor.hashlib.sha256

    class Pinned:
        def hexdigest(self):
            return "a78449c24e7722fcc3feaf76a7ce7437a28812aeab6044ef171d66f86b4001c1"

    def bound(data):
        return Pinned() if data == marker.read_bytes() else real(data)

    monkeypatch.setattr(monitor.hashlib, "sha256", bound)
    assert monitor._apply_research_pause(tmp_path, q)["jobs"][key]["state"] == "paused"
    for amendment in [
        dict(updated_at="later"),
        dict(state="running"),
        dict(failure={"message": "1"}),
    ]:
        target.write_text(json.dumps(dict(old, **amendment)))
        assert monitor._apply_research_pause(tmp_path, q) == q


@pytest.mark.parametrize("width,size", [(1, 37), (7, 37), (9, 36), (35, 36), (36, 36)])
def test_sums_match_original_block_draws_including_partial_tail(width, size):
    t = dict(
        series=np.random.default_rng(13).normal(size=size).tolist(),
        seed=71,
        block=width,
        draws=777,
    )
    old = worker.bootstrap(t, "dense")
    for m in ("rolling", "prefix"):
        np.testing.assert_allclose(worker.bootstrap(t, m), old, rtol=0, atol=1e-9)
    assert worker.key(t) != worker.key(dict(t, seed=72))


def test_domain_shift_and_negative_controls(monkeypatch):
    plan = e.pinned()["policy"]
    monkeypatch.setattr(
        oracle,
        "tokenizer",
        lambda: type("T", (), {"encode_ordinary": lambda _, s: s.encode()})(),
    )
    bundle, truth = oracle.make_workload(plan, "dev", 131)
    baseline = plan["baseline"]

    def check(**edits):
        g = dict(baseline, **edits)
        reply = worker.execute(dict(bundle, genome=g))
        return oracle.assess(reply, truth, g, plan["accept"])

    assert check()["correct"]
    compiled = check(kernel="rolling", reuse=True, workflow="compiled", lookup="index")
    assert compiled["correct"] and compiled["would_send_o200k"] == 0
    assert check(context="lossy")["false_approvals"] > 0
    assert check(kernel="thin")["errors"] == ["numeric"]
    assert all(q["domain"] != "archive" for q in bundle["queries"])


def test_no_arbitrary_programs_or_threshold_edits():
    p = e.pinned()["policy"]
    g = p["baseline"]
    for delta in [
        dict(kernel="shell"),
        dict(reuse=1),
        dict(accept=True),
        dict(fee=0),
        dict(path="/tmp/x"),
    ]:
        with pytest.raises(ValueError):
            e.validate(p, {**g, **delta})
    score = dict(
        admissible=True,
        e2e=1.0,
        profile=dict(child_rss_kib=1024, statistics=0.9),
        would_send_o200k=77,
        complexity=4,
        max_abs_error_bp=0.0,
    )
    faster = dict(score, e2e=0.3)
    assert e.comparison([score] * 4, [faster] * 4, p["accept"])["accepted"]
    broken = dict(faster, admissible=False)
    assert not e.comparison([score] * 4, [faster] * 3 + [broken], p["accept"])[
        "accepted"
    ]
    assert e.pareto({"a": score, "b": faster, "c": broken}) == ["b"]


def test_reflection_removes_observed_failure_modes():
    p = e.pinned()["policy"]
    before = worker.mutate(p["baseline"], "repair", {}, [], 3)
    after = worker.mutate(p["baseline"], "repair", {}, ["numeric", "rule"], 3)
    assert any(g["kernel"] == "thin" for g in before)
    assert not any(g["kernel"] == "thin" or g["context"] == "lossy" for g in after)


def test_no_unverified_rollback_target(tmp_path):
    spec = e.pinned()
    a = e.Engine(tmp_path, spec)
    review = {"champion": spec["policy"]["baseline"]}
    e.put(tmp_path / "review.json", review)
    a.validate_history()
    a.state["head"] = "unreviewed"
    with pytest.raises(ValueError, match="head drift"):
        a.validate_history()
    b = copy.deepcopy(spec)
    b["policy"]["budget"]["launches"] += 1
    with pytest.raises(ValueError, match="immutable"):
        e.Engine(tmp_path, b)


def test_billing_is_persistent_and_refuses_replay_drift(tmp_path, monkeypatch):
    a = e.Engine(tmp_path, e.pinned())

    def fake(request, budget):
        return {"proposals": [a.policy["baseline"]]}, {}

    monkeypatch.setattr(e.sandbox, "invoke", fake)
    r = a.call("t", dict(op="propose"))
    assert a.call("t", dict(op="propose")) == r and a.state["billed"] == ["t"]
    with pytest.raises(ValueError, match="different request"):
        a.call("t", dict(op="propose", changed=True))
    doc = e.load(tmp_path / "calls/t.json")
    doc["result"]["e2e"] += 1
    e.put(tmp_path / "calls/t.json", doc)
    with pytest.raises(ValueError, match="receipt mismatch"):
        a.call("t", dict(op="propose"))
    a.state["billed"] = ["t"] * a.policy["budget"]["launches"]
    with pytest.raises(ValueError, match="compute cap"):
        a.call("extra", dict(op="propose"))
