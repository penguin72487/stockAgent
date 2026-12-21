"""Only a structural research proposal crosses the design boundary."""

from pathlib import Path
import json
import sys
import os

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.propose_rsi_architecture import propose
from scripts.plan_rsi_demand import build
from stockagent.research.rsi.astra import fields
from stockagent.research.rsi.engine import require, load, put

OPS = Path("artifacts/operations/rsi-inventory-20261221/design")
PARENT = Path("artifacts/operations/rsi-demand-20261221/next-plan.json")
CHOICES = dict(
    mapping=["relative", "curved", "interaction"], memory=["expanding", "recent"]
)


def design():
    prior = build()
    require(load(PARENT) == prior and not prior["launch"], "changed research lessons")
    OPS.mkdir(parents=True, exist_ok=True)
    prompt = """You are evolving research methodology only. No observations, model outcomes, decisions, assets, signs, values, weights, trading instructions or forecasts. No tools. Choose an abstract basis for a causal numeric regression trained on two lagged channels and two consecutive additive components of a future observation. The independent numerical learner fits all parameters and controls. Relative uses cross-sectional deviations, curved adds bounded odd features and interaction adds state times deviations. Recent uses exponentially discounted training moments, expanding equal time weights. Choose one challenger. Give a falsifiable property and an engineering verification principle, no unsupported claims or coefficients. These design requirements were compiled from a development-only archive.\n"""
    short = prior["architecture_only"]["guidance"]
    answer = propose(
        OPS,
        "structure",
        prompt + json.dumps(short),
        fields(
            **{k: dict(type="string", enum=v) for k, v in CHOICES.items()},
            hypothesis=dict(type="string"),
            verification=dict(type="string"),
        ),
    )
    require(all(answer[k] in v for k, v in CHOICES.items()), "unknown ID")
    require(
        load(OPS / "structure.json")["result"]["tool_calls"] == 0,
        "unexpected design tools",
    )
    proposal = {k: answer[k] for k in CHOICES}
    path = OPS / "typed.json"
    if not path.exists():
        put(path, proposal)
    require(load(path) == proposal, "different proposal")
    return proposal


if __name__ == "__main__":
    os.umask(0o077)
    print(json.dumps(design()))
