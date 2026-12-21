"""Structure-only compiler. No observations, decision labels, outcomes, or execution interface."""

from pathlib import Path
import json
import os
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.propose_rsi_architecture import propose
from scripts.audit_rsi_inventory import proposal
from stockagent.research.rsi.astra import fields
from stockagent.research.rsi.engine import put, load, require


def build():
    prior = proposal()
    require(
        prior
        == load(Path("artifacts/operations/rsi-inventory-20261221/next-plan.json"))
        and not prior["launch"],
        "unverified parent",
    )
    root = Path("artifacts/operations/rsi-opportunity-20261221/design")
    root.mkdir(exist_ok=True, parents=True)
    design = prior["architecture_only"]
    request = (
        """Propose one structural hypothesis about censored waiting-time estimation on irregular time series. No observations or outcomes are provided. No tools, weights, thresholds, decisions, predictions or suggestions of what to buy or sell. An offline numerical estimator will fit every parameter. Choose either a linear representation or a state/interactions basis for an opportunity-cost challenger. Choose expanding or exponentially discounted block moments for that challenger. State a falsifiable limitation in prose. No trade logic. Design guidance only: """
        + json.dumps(design["guidance"])
    )
    answer = propose(
        root,
        "hypothesis",
        request,
        fields(
            basis=dict(type="string", enum=["core", "interaction"]),
            memory=dict(type="string", enum=["expanding", "recent"]),
            limitation=dict(type="string"),
        ),
    )
    require(load(root / "hypothesis.json")["result"]["tool_calls"] == 0, "no tools")
    structure = {k: answer[k] for k in ("basis", "memory")}
    require(
        structure["basis"] in ("core", "interaction")
        and structure["memory"] in ("expanding", "recent"),
        "invalid grammar",
    )
    p = root / "typed.json"
    if not p.exists():
        put(p, structure)
    require(load(p) == structure, "changed choice")
    return structure


if __name__ == "__main__":
    os.umask(0o077)
    print(json.dumps(build()))
