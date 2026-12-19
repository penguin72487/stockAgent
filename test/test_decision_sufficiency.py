"""Synthetic checks for the bounded TW study. These tests need no market data."""
import numpy as np
import pytest
import torch

from scripts import research_tw_decision_sufficiency as search
from scripts import report_tw_decision_sufficiency as report


@pytest.fixture
def panel():
    fields = torch.tensor([[.015, .3, 150000., .02, 1.],
                           [-.02, -.2, 85000., .015, 1.],
                           [.4, .75, 9000., .1, 1.]]).repeat(3, 1, 1)
    valid = torch.tensor([[True, True, False], [True, False, True], [False]*3])
    return fields, valid


@pytest.mark.parametrize("arm", ["constant", "bit", "magnitude", "relative_bit",
                                 "relative", "relative_hold", "interaction"])
def test_policy_is_causal_masked_and_margin_bounded(panel, arm):
    f, mask = panel
    original = search.policy(f, mask, arm, 1, .24)
    targets = original[..., 0] if arm == "relative_hold" else original
    assert torch.all(targets[~mask] == 0) and torch.isfinite(original).all()
    assert torch.all(targets.abs().sum(1) <= .200001)
    f[1:] *= 2
    f[0, 2, 0] = -100.
    later = search.policy(f, mask, arm, 1, .24)
    torch.testing.assert_close(original[0], later[0], rtol=0, atol=0)
    with pytest.raises(ValueError, match="prior fields"):
        search.policy(torch.cat([f, f], dim=-1), mask, arm, 1, .24)


def test_direction_is_sufficient_for_bit_but_not_for_scaled_positions(panel):
    f, mask = panel
    modified = f.clone()
    modified[:, 0, 0] *= 2
    def sizes(x, arm):
        return search.policy(x, mask, arm, -1, .12)
    torch.testing.assert_close(sizes(f, "bit"), sizes(modified, "bit"))
    assert not torch.allclose(sizes(f, "magnitude"), sizes(modified, "magnitude"))
    torch.testing.assert_close(sizes(f, "relative_hold")[..., 0], sizes(f, "relative"))
    f[..., 4] = 0
    assert not sizes(f, "constant").any()


def test_sealed_years_and_selection_boundary():
    with pytest.raises(ValueError, match="locked calendar"):
        search.year_block({}, 2026)
    order = ["cash", "simple", "complex"]
    assert search.choose(dict(cash=0, simple=.8, complex=1), order, 1) == "cash"
    assert search.choose(dict(cash=0, simple=.8, complex=1.5), order, 1) == "simple"
    with pytest.raises(ValueError):
        search.choose(dict(cash=0, simple=np.nan, complex=2), order, 1)
    assert search.score([dict(log_sum=.001, n=2), dict(log_sum=0., n=8)]) == pytest.approx(1.)


def test_calendar_bootstrap_and_first_loss():
    years = np.repeat([2024, 2025], [10, 11])
    draws = report.paired_blocks(years, 4, 12, 13)
    np.testing.assert_array_equal(years[draws], np.tile(years, (12, 1)))
    np.testing.assert_array_equal(draws, report.paired_blocks(years, 4, 12, 13))
    with pytest.raises(ValueError):
        report.paired_blocks(years, 11, 1, 1)
    r = np.array([-.1, .03, .02, .001])
    state = np.array([True, False, True, False])
    assert report.metrics(r, r, state)["mdd"] == pytest.approx(np.expm1(-.1))
    flat = report.metrics(np.zeros(4), r, state)
    assert flat["sharpe"] is flat["sortino"] is flat["up_corr"] is None


def test_saved_choice_must_be_reproducible_without_confirmation_scores():
    design = dict(tie_order=["cash", "bit"], arms=["bit"], near_best_bp=1.,
                  training_years=[2020], validation_years=[2021],
                  locked_confirmation=[2022], excluded_from_research=[2026])
    seal = dict(scores={"cash": 0, "bit": .3}, selected="cash", indices={"bit": 1})
    held = dict(seal, scores={"cash": 0, "bit": 99.})
    report.verify_design(design, seal, held)
    with pytest.raises(ValueError, match="post-selection"):
        report.verify_design(design, dict(seal, selected="bit"), dict(held, selected="bit"))
    with pytest.raises(ValueError, match="leaking"):
        report.verify_design(dict(design, locked_confirmation=[2021]), seal, held)


def test_no_refitting_or_deduplication_in_confirmation():
    design = dict(tapes=["0845", "0900"], parameters=[[1, .12]], locked_confirmation=[2024])
    rows = [dict(year=2024, clock=c, alive=True, n=200, log_sum=.01) for c in design["tapes"]]
    trial = dict(phase="confirm", arm="bit", parameter=[1, .12], fit=[[]], results=rows)
    report.verify_trial(trial, design, "bit", "confirm", 0)
    for changed in (dict(fit=[rows]), dict(results=rows[:1]*2), dict(results=[])):
        with pytest.raises(ValueError, match="duplicate"):
            report.verify_trial(dict(trial, **changed), design, "bit", "confirm", 0)
