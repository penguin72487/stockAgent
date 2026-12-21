"""No real holdout, ledger, trainer or production role."""

import numpy as np
import pytest

from scripts import research_rsi_transfer as transfer
from stockagent.research.rsi import paired, worker


@pytest.mark.parametrize("kernel", ["columns", "histogram"])
def test_distinct_design_tail_and_exact_repeats(kernel):
    rng = np.random.default_rng(41)
    jobs = [
        dict(
            series=rng.uniform(-0.03, 0.03, n).tolist(),
            block=width,
            draws=draws,
            seed=seed,
        )
        for n, width, draws, seed in [
            (17, 3, 301, 5),
            (18, 6, 420, 9),
            (17, 3, 301, 5),
            (17, 3, 301, 6),
            (7, 7, 102, 4),
            (12, 1, 100, 0),
        ]
    ]
    jobs.append(jobs[1])
    actual = paired.paired_intervals(jobs, kernel)
    np.testing.assert_allclose(
        actual, transfer.answers(dict(statistics=jobs)), atol=1.0e-9, rtol=0.0
    )
    assert actual[-1] == actual[1]


@pytest.mark.parametrize("blind", [True, False])
def test_blinded_gate_with_missing_and_contradictory_fields(blind):
    mask = np.random.default_rng(29).random((29, 201)) > 0.66
    tasks, expected = transfer.challenge(mask, [2012, "0845", 29, 7, 299], 4343, blind)
    for gen in [
        dict(
            kernel="columns",
            workflow="single",
            lookup="index",
            context="fields",
            examples=False,
            reuse=True,
            order="reverse",
        ),
        dict(
            kernel="histogram",
            workflow="compiled",
            lookup="project",
            context="fields",
            examples=False,
            reuse=True,
            order="forward",
        ),
    ]:
        response = paired.paired_execute(dict(tasks, genome=gen), worker.execute)
        assert response["actions"] == expected
        np.testing.assert_allclose(
            response["stats"], transfer.answers(tasks), atol=1.0e-9, rtol=0.0
        )


def test_controller_ignores_fast_wrong_experiment_and_keeps_lock(tmp_path):
    prior = {"kernel": "rolling", "workflow": "compiled", "lookup": "index"}
    rows = [
        dict(seconds=s, program=dict(prior, kernel=k), score=dict(correct=c))
        for s, k, c in (
            (1, "rolling", True),
            (0.3, "histogram", True),
            (0.1, "columns", False),
        )
    ]
    assert transfer.propose(prior, rows, True)[1]["kernel"] == "histogram"
    transfer.freeze(tmp_path, "lock.json", rows)
    with pytest.raises(ValueError):
        transfer.freeze(tmp_path, "lock.json", rows[::-1])
