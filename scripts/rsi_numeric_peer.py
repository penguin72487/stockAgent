"""Run a user-triggered successor using only a typed numeric registry on the frozen Vast release."""

import fcntl
import json
import re
from pathlib import Path

# This file is transported to the numerical release with no Codex libraries.
import run_rsi_trading as trainer
from stockagent.research.numeric_policy import check_layout, NumericPolicy


def run(request):
    trainer.torch.set_num_threads(1)
    trainer.torch.set_num_interop_threads(1)
    cfg, plan, _, base = trainer.setup()
    trainer.need(
        set(request) == {"base", "turn", "designs", "mode", "launcher"},
        "unexpected fields",
    )
    trainer.need(
        trainer.digest(base) == request["base"]
        and re.fullmatch(r"[a-f0-9]{64}", request["launcher"]),
        "unknown numerical release",
    )
    name = request["turn"]
    trainer.need(
        re.fullmatch(r"study-[a-z0-9][a-z0-9_-]{1,42}", name), "invalid run name"
    )
    designs = request["designs"]
    trainer.need(set(designs) == {"design0", "design1"}, "unregistered topology")
    for layout in designs.values():
        check_layout(layout)
    # Only accepted structure identifiers may cross into this host.
    cfg["designs"].update(designs)
    cfg["artifacts"] = "artifacts/markets/tw_rsi_" + name
    folder = Path("/root/stockAgent") / cfg["artifacts"]
    binding = dict(base=base, policy=cfg, launcher=request["launcher"])
    identity = trainer.digest(binding)
    mode = request["mode"]
    trainer.need(mode in ("plan", "run", "replay"), "invalid step")
    if mode == "plan":
        return dict(folder=cfg["artifacts"], binding=identity, model_calls=0)
    if mode == "replay":
        trainer.need((folder / "report.json").is_file(), "missing study")
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (folder / "owner.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        trainer.persist(folder / "study.json", binding)
        if mode == "run" and not (folder / "report.json").exists():
            trainer.sequence(cfg, plan, folder, identity)
        report = trainer.sequence(cfg, plan, folder, identity, verify_only=True)
        for label, which in (
            ("development", "validation"),
            ("review", "retrospective"),
        ):
            trainer.prepare(plan, label, cfg)
            for key, layout in cfg["designs"].items():
                candidate = NumericPolicy.unpack(
                    trainer.read(folder / "models" / (key + ".json"))
                )
                trainer.need(
                    layout == candidate.layout, "released architecture changed"
                )
                expected = report[which][key]
                saved = trainer.read(
                    folder / label / (expected["policy_id"] + ".json")
                )["record"]
                trainer.need(
                    trainer.digest(saved) == expected["evidence"], "changed evidence"
                )
                for clock, market in trainer._MARKETS.items():
                    trainer.need(
                        trainer.execute(candidate, market) == saved["arms"][clock],
                        "non-reproducible policy",
                    )
        return dict(
            folder=cfg["artifacts"],
            registry=identity,
            report=trainer.digest(report),
            replayed=20,
            financial_admission=False,
            model_calls=0,
        )
