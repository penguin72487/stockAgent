"""Adversarial engineering checks. No access to production, market archives or final tasks."""

import numpy as np
import pytest

from stockagent.research.rsi import asof_challenges as tasks
from stockagent.research.rsi import asof_program as operators
from stockagent.research.rsi import asof_study as controller
from stockagent.research.rsi import worker


@pytest.mark.parametrize("op", controller.METHODS)
def test_late_cancellations_empty_missing_and_closed_endpoints(op):
    events = [[3, 3, 7], [3, 9, -7], [3, 3, 0], [2, 5, 2], [9, 10, 1], [0, 0, 5]]
    queries = [
        [3, 4, 2],
        [3, 4, 3],
        [3, 4, 9],
        [3, 3, 8],
        [0, 3, 8],
        [0, 10, 10],
        [3, 4, 3],
    ]
    actual, _ = operators.windows(events, queries, op)
    assert actual.tolist() == [[0, 0], [2, 7], [3, 0], [0, 0], [2, 7], [6, 8], [2, 7]]
    assert operators.windows([], queries, op)[0].shape == (len(queries), 2)
    assert operators.windows(events, [], op)[0].shape == (0, 2)
    with pytest.raises(ValueError):
        operators.windows(events, [[4, 2, 5]], op)


@pytest.mark.parametrize("style", range(3))
@pytest.mark.parametrize("delayed", [False, True])
def test_rules_and_rectangles(style, delayed):
    rng = np.random.default_rng(73)
    data = tasks.make_case(
        [670, 270, 95, style],
        31416,
        masks=(rng.random((95, 190)) < 0.8, rng.random((95, 190)) < 0.5)
        if delayed
        else None,
    )
    expected = tasks.oracle_rows(data)
    for m in controller.METHODS:
        for p in ("prior", "catalog", "verbose", "compact"):
            for flow in ("pre", "post"):
                reply = operators.execute_range(
                    dict(data, plan=dict(prompt=p, method=m, workflow=flow)),
                    worker.execute,
                )
                assert reply["rows"] == expected
    bad = operators.execute_range(
        dict(data, plan=dict(controller.CONTROL, prompt="drop")), worker.execute
    )
    assert bad["rows"] != expected


def test_limit_changes_algorithm_only():
    x = list(range(2001))
    for kind in ("boundaries", "events"):
        a, actual = operators.windows(
            [[i, i + 1, 1] for i in x], [[i, i + 1, i + 1] for i in x], kind
        )
        assert actual == "sweep"
        assert a.tolist() == [[1, 1]] * len(x)


def test_learner_uses_both_cost_and_constraint_failures():
    rows = []
    for n in (10, 15, 22, 30, 31):
        costs = dict.fromkeys(controller.METHODS, 2.0)
        costs["sweep"] = 0.01 if n < 20 else 1.0
        costs["events"] = 1.0 if n < 20 else 0.01
        costs["scan"] = None if n == 22 else 0.001
        rows.append(dict(features=dict(rows=n), costs=costs))
    fitted = controller.fit(rows, 0)
    assert fitted["rejected"] == ["scan"] and fitted["adaptive"]["low"] == "sweep"
    assert fitted["adaptive"]["high"] == "events"
    assert controller.fit(rows, 20)["adaptive"] == fitted["fixed"]


def test_isolated_typed_interface(tmp_path):
    import os

    if os.geteuid() != 0:
        pytest.skip("dedicated root-owned capsule only")
    launch = controller.chamber(tmp_path)
    data = tasks.make_case([370, 42, 183, 1], 202)
    for method in controller.METHODS:
        result, cost = launch(
            dict(
                data,
                op="assess",
                plan=dict(method=method, prompt="catalog", workflow="pre"),
            ),
            dict(
                child_input_mib=6,
                child_output_mib=8,
                child_cpu_s=10,
                child_wall_s=15,
                child_memory_mib=1024,
            ),
        )
        assert result["rows"] == tasks.oracle_rows(data)
        assert (
            cost["isolation"]["network"] is False
            and cost["isolation"]["filesystem"] is False
        )
