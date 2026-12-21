"""Compile reproducible research lessons from development receipts only, never market actions."""

from scripts.audit_rsi_demand import (
    ROOT,
    IDENTITY,
    CLOCKS,
    file_sha,
    read,
    require,
    sha,
)

PINS = {
    "selection.json": "912cd3d942d95153e7eeaec5f272d86ca867590f405a67cffe9ea53ab0480600",
    "fixed-pairs.json": "55b3c11f7381135787ef6d5ca11023b15b76ddbc139f0d57d7bba8565d6b99a5",
    "fit-lock.json": "48dd65544110c1545318b03dd19f9250bfe52c1b1ca318ecddd7700d7c8ac65a",
}


def compare(continuous, discrete):
    rows = []
    for clock in CLOCKS:
        base = continuous["scores"]["clocks"][clock]
        changed = discrete["scores"]["clocks"][clock]
        rows.append(
            dict(
                clock=clock,
                net_delta=changed["net"] - base["net"],
                mdd_delta=changed["mdd"] - base["mdd"],
            )
        )
    return rows


def build(root=ROOT):
    def load(name):
        require(file_sha(root / name) == PINS[name], "development receipt changed")
        return read(root / name)

    selection = load("selection.json")
    require(selection["study"] == IDENTITY, "wrong parent")
    val = selection["validation"]
    train = load("fit-lock.json")
    pairs = load("fixed-pairs.json")
    contrasts = {}
    for k, counter in pairs.items():
        base = k.removesuffix("_toggle")
        original = val[base]
        a, b = original["policy"], counter["policy"]
        require(
            a["parameters"] == b["parameters"]
            and dict(a["layout"], lot_aware=not a["layout"]["lot_aware"])
            == b["layout"],
            "not fixed weights",
        )
        contrasts[base] = (
            compare(counter, original)
            if a["layout"]["lot_aware"]
            else compare(original, counter)
        )
    harm = sum(
        row["net_delta"] < 0 and row["mdd_delta"] < 0
        for rows in contrasts.values()
        for row in rows
    )
    regressions = [
        k
        for k in val
        if train[k]["scores"]["minimum"] >= 0 and val[k]["scores"]["minimum"] < 0
    ]
    plans = []
    if harm:
        plans.append(
            dict(
                problem="fixed_weights_return_and_drawdown_loss",
                cases=harm,
                test="Compare the incremental utility of a one-unit inventory change with holding and cash, using causal costs and the exact recurrent executor.",
            )
        )
    if regressions:
        plans.append(
            dict(
                problem="chronological_sign_reversal",
                families=regressions,
                test="Challenge static common exposure with an estimator of temporally transferable residual value. Hold the evaluation years fixed.",
            )
        )
    if not selection["decision"]["survivors"]:
        plans.append(
            dict(
                problem="no_qualified_model",
                test="Retain abstention and a simple refit as controls. Measure whether the action changes at fixed cost when the representation changes.",
            )
        )
    guide = [item["test"] for item in plans]
    return dict(
        parent=IDENTITY,
        receipts=PINS,
        through="2023-12-29",
        contrasts=contrasts,
        questions=plans,
        architecture_only=dict(guidance=guide, digest=sha(guide)),
        launch=False,
        promotion=False,
    )
