"""Tests for the hard boundary between design-time Codex and numeric portfolio policies."""

from __future__ import annotations
import ast
import json
from pathlib import Path

import pytest
import torch

from scripts import run_rsi_trading as owner
from scripts import propose_rsi_architecture as architect
from stockagent.research.aqrs_tw import Observations
from stockagent.research import numeric_policy as models

CFG = json.loads(owner.POLICY.read_bytes())


def observations():
    a = torch.tensor(
        [
            [0.03, 0.02, 0.04, -0.01],
            [0.01, -0.03, 0.05, -0.02],
            [0.0, 0.01, 0.0, 0.04],
            [0.01, -0.01, 0.0, 0.0],
        ]
    )
    b = torch.tensor(
        [
            [-0.01, 0.04, 0.02, 0.1],
            [0.04, -0.02, 0.05, -0.04],
            [0.0, 0.005, 0.1, -0.03],
            [0.0, 0.0, 0.0, 0.0],
        ]
    )
    m = torch.ones_like(b, dtype=torch.bool)
    m[0, -1] = False
    m[2] = False
    return Observations(a, b, m)


@pytest.mark.parametrize("name", list(CFG["designs"]))
def test_numeric_only_pit_budget_replay(name):
    layout = CFG["designs"][name]
    x = observations()
    pop = models.generation(layout, 42, 0, [], 8)
    p = pop[0]
    result = p.request(x, 0.2)
    assert result.shape == (4, 4) and torch.isfinite(result).all()
    assert (result.abs().sum(1) <= 0.200001).all() and result[
        ~x.eligible
    ].count_nonzero() == 0
    assert torch.equal(
        result,
        models.NumericPolicy.unpack(json.loads(json.dumps(p.pack()))).request(x, 0.2),
    )
    x.stock[0, -1] = torch.nan
    x.stock[2:] = 5
    x.future[-1] = -10
    assert torch.equal(result[:2], p.request(x, 0.2)[:2])
    zero = models.NumericPolicy(layout, (0.0,) * len(p.parameters))
    assert torch.count_nonzero(zero.request(x, 0.2)) == 0
    updated = models.generation(layout, 42, 1, pop[:3], 8)
    assert updated[0].pack() != p.pack() and len(updated) == 8
    with pytest.raises(ValueError):
        models.NumericPolicy.unpack(dict(p.pack(), prompt="order request"))


def test_no_language_dependency_in_numeric_workers():
    for path in [models.__file__, owner.__file__]:
        tree = ast.parse(Path(path).read_bytes())
        deps = [
            alias.name
            for n in ast.walk(tree)
            if isinstance(n, ast.Import)
            for alias in n.names
        ]
        deps.extend(
            n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)
        )
        assert not any(
            t in item
            for item in deps
            for t in ("astra", "codex", "openai", "transformers", "subprocess")
        )
    assert set(architect.FIELDS) == set(models.FEATURES)
    assert set(architect.BLOCKS) == set(models.WIDTH)
    spec = CFG["designs"]["design0"]
    assert (
        architect.project(dict(spec, sign="buy", weights=[0, 1], hypothesis="ignored"))
        == spec
    )
    for extra in ("order", "side", "text", "prompt", "parameters", "leverage"):
        with pytest.raises(ValueError):
            models.check_layout(dict(spec, **{extra: 1}))


def test_risk_validation_gate_uses_both_clocks_and_can_choose_cash():
    record = dict(
        score={"worst_bp": 2.0, "worst_mdd": -0.07}, policy={"parameters": [0.0]}
    )
    assert owner.screen({"model": record}, CFG["search"]) == "model"
    for key, bad in (("worst_bp", 0.5), ("worst_mdd", -0.16)):
        r = dict(record, score=dict(record["score"], **{key: bad}))
        assert owner.screen({"model": r}, CFG["search"]) == "cash"


def test_paired_model_signed_and_masked():
    layout = CFG["designs"]["factor"]
    p = models.NumericPolicy(layout, (1.0, 0.0, 0.0, 0.0, 2.0, -5.0))
    data = observations()
    prediction = p.request(data, 0.2)
    assert prediction[1].min() < 0 < prediction[1].max()
    data.future[0, 0] = torch.nan
    with pytest.raises(ValueError):
        p.request(data, 0.2)


def test_parent_feedback_is_structure_only_and_does_not_open_a_new_run(
    tmp_path, monkeypatch
):
    from scripts import rsi_policy_turn as turns

    legacy = "study-parent"
    folder = tmp_path / legacy
    folder.mkdir()
    monkeypatch.setattr(turns, "ROOT", tmp_path)
    models = {n: CFG["designs"][n] for n in ("design0", "design1")}
    (folder / "registry.json").write_text(json.dumps(dict(designs=models)))
    (folder / "report.json").write_text("unreadable")
    assert turns.prior(legacy) == models
    assert all(set(m) == {"block", "features"} for m in turns.prior(legacy).values())
    for name in ("../study", "genesis-20261221", "study-abc/def", "study-.."):
        with pytest.raises(ValueError):
            turns.valid(name)


def test_directional_prompt_run_is_not_an_active_entry(monkeypatch):
    from scripts import run_rsi_research as entrance

    for action in ("run", "restore"):
        monkeypatch.setattr(
            "sys.argv", ["research", action, "--turn", "genesis-20261221"]
        )
        with pytest.raises(SystemExit) as rejected:
            entrance.main()
        assert rejected.value.code == 2


def test_heldout_never_selects_the_model():
    # Arbitrarily good review results cannot rescue a failed validation rule.
    only_validation = {
        "score": {"worst_bp": -2.0, "worst_mdd": -0.02},
        "retrospective": {"worst_bp": 1e4},
        "policy": {"parameters": [0.0]},
    }
    assert owner.screen({"used_to_fail": only_validation}, CFG["search"]) == "cash"
