"""Offline Vast study. Accept a frozen topology registry and numeric inputs only."""

from __future__ import annotations

import argparse
import datetime
import fcntl
import json
import math
import multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import os
import sys
import time
import hashlib

import numpy as np
import torch
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.research import aqrs_tw as source, aqrs_verify as verify
from stockagent.research.numeric_policy import (
    NumericPolicy,
    check_layout,
    feature_bank,
    generation,
)

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "configs/research/rsi_numeric_policy.json"
PIN = "1443794cd057f9f9693c2f226a4339b45c7449e933ca20cf6cc634cc7029c2af"
_MARKETS = {}
_FEATURES = {}
_SET = {}


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(p):
    return json.loads(p.read_bytes())


def digest(obj):
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    ).hexdigest()


def persist(path, doc):
    if path.exists():
        need(read(path) == doc, "changed immutable evidence " + path.name)
    else:
        atomic_write_json(path, doc, durable=True, mode=0o600)
    return doc


def stamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def statistics(raw, offset):
    values = np.array(raw["log_returns"][offset:], dtype=np.float64)
    need(len(values) > 0 and np.isfinite(values).all(), "bad daily series")
    out = verify.metrics(values)
    downside = np.sqrt(np.mean(np.minimum(values, 0.0) ** 2))

    def ratio(std):
        return float(values.mean() * math.sqrt(252) / std) if std > 0 else None

    out.update(
        sharpe=ratio(values.std()),
        sortino=ratio(downside),
        both=int(sum(raw["both"][offset:])),
        active=int(sum(raw["active"][offset:])),
        short=int(sum(raw["short"][offset:])),
        long=int(sum(raw["long"][offset:])),
    )
    return out


def summarize(arms, offset):
    measures = {k: statistics(arms[k], offset) for k in ("0845", "0900")}
    return dict(
        clocks=measures,
        worst_bp=min(m["bp"] for m in measures.values()),
        worst_mdd=min(m["mdd"] for m in measures.values()),
    )


def prepare(plan, stage, config):
    global _MARKETS, _FEATURES, _SET
    _FEATURES = {}
    _MARKETS = {}
    _SET = config["search"]
    for clock in config["clocks"]:
        market = source.load_market(plan, clock, stage)
        _MARKETS[clock] = market
        bank = feature_bank(market.observed)
        for layout in config["designs"].values():
            cols = tuple(layout["features"])
            if (clock, cols) not in _FEATURES:
                _FEATURES[clock, cols] = torch.stack([bank[k] for k in cols], -1)
    return {k: m.calendar.fingerprint for k, m in _MARKETS.items()}


@torch.inference_mode()
def execute(policy, market, features=None):
    obs = market.observed
    cap = _SET["cap"]
    weights = (
        policy.request(obs, cap)
        if features is None
        else policy.forward(features, obs.eligible, cap)
    )
    run = source.run_futures_account_calendar_torch(
        market.calendar,
        weights,
        market.execution,
        market.events,
        initial_capital=10000000.0,
        return_weights_history=True,
        return_margin_audit=False,
    )
    ledger = run.account_ledger
    qty = ledger.contract_quantities_history
    r = run.decision_log_returns.double().numpy()
    need(
        bool(ledger.final_alive)
        and np.isfinite(r).all()
        and torch.equal(qty, qty.round()),
        "invalid or defaulted account",
    )
    held = qty[torch.from_numpy(market.calendar.decision_indices)]
    long = (held > 0).any(1)
    short = (held < 0).any(1)
    active = long | short
    return dict(
        dates=market.calendar.decision_dates.astype(str).tolist(),
        log_returns=r.tolist(),
        long=long.tolist(),
        short=short.tolist(),
        both=(long & short).tolist(),
        active=active.tolist(),
        held_days=int(active.sum()),
        both_days=int((long & short).sum()),
        account_days=len(qty),
        terminal_lots=int(qty[-1].abs().sum()),
        turnover=float(ledger.turnovers.double().sum()),
        terminal=float(ledger.final_equity_scale),
        eligible=int(obs.eligible.sum()),
        action_sha=source.digest(weights.numpy()),
        lots_sha=source.digest(qty.numpy()),
        decision_lots=[source.digest(row) for row in held.numpy()],
        calendar=market.calendar.fingerprint,
    )


def evaluate(payload):
    policy = NumericPolicy.unpack(payload)
    t = time.perf_counter()
    arms = {
        k: execute(policy, m, _FEATURES[k, tuple(policy.layout["features"])])
        for k, m in _MARKETS.items()
    }
    return dict(policy=payload, arms=arms, seconds=time.perf_counter() - t)


def ranked(rows):
    return sorted(rows, key=lambda r: (-r["score"]["worst_bp"], digest(r["policy"])))


def panel(pool, folder, registry, policies, stage, plan, offset):
    """Keep a parent-owned resumable cache. Identical numeric policies share exactly one replay per stage."""
    unique = {digest(p): p for p in policies}
    paths = {h: folder / stage / (h + ".json") for h in unique}
    pending = [h for h in unique if not paths[h].exists()]
    if pending:
        need(pool is not None, "missing trial in completed panel")
        for h, row in zip(
            pending, pool.map(evaluate, [unique[h] for h in pending]), strict=True
        ):
            need(row["policy"] == unique[h], "wrong policy")
            verify.score(plan, stage, row["arms"])
            row.update(
                registry=registry, stage=stage, score=summarize(row["arms"], offset)
            )
            persist(paths[h], dict(record=row, sha256=digest(row)))
    out = []
    for h, p in unique.items():
        data = read(paths[h])
        row = data["record"]
        need(
            row["policy"] == p
            and row["stage"] == stage
            and row["registry"] == registry
            and digest(row) == data["sha256"],
            "cache mismatch",
        )
        verify.score(plan, stage, row["arms"])
        need(row["score"] == summarize(row["arms"], offset), "invalid measurement")
        out.append(row)
    return out


def screen(cases, rules):
    # Flat cash is always available. No forced exposure or post-review ranking.
    ok = [
        k
        for k, r in cases.items()
        if r["score"]["worst_bp"] > rules["min_validation_bp"]
        and r["score"]["worst_mdd"] >= -rules["maximum_drawdown"]
    ]
    return (
        min(
            ok,
            key=lambda k: (
                -cases[k]["score"]["worst_bp"],
                len(cases[k]["policy"]["parameters"]),
                k,
            ),
        )
        if ok
        else "cash"
    )


def reduce_record(row):
    return dict(
        policy_id=digest(row["policy"]), score=row["score"], evidence=digest(row)
    )


def sequence(config, plan, out, identity, *, verify_only=False):
    settings = config["search"]
    designs = config["designs"]
    folds = {}

    def pool(stage):
        if verify_only:
            return None
        prepare(plan, stage, config)
        return ProcessPoolExecutor(
            max_workers=settings["workers"], mp_context=mp.get_context("fork")
        )

    def status(stage, **kwargs):
        if verify_only:
            return
        doc = dict(at=stamp(), phase=stage, **kwargs)
        atomic_write_json(out / "progress.json", doc, mode=0o600)
        print(json.dumps(doc), flush=True)

    trainer = pool("fit")
    archive = {k: [] for k in designs}
    try:
        for i in range(settings["rounds"]):
            population = {}
            proposals = []
            for key, layout in designs.items():
                parents = [
                    NumericPolicy.unpack(row["policy"])
                    for row in ranked(archive[key])[: settings["elites"]]
                ]
                group = generation(
                    layout, settings["seed"], i, parents, settings["population"]
                )
                population[key] = [p.pack() for p in group]
                proposals.extend(population[key])
            status("fitting", generation=i + 1, proposals=len(proposals))
            rows = panel(trainer, out, identity, proposals, "fit", plan, 0)
            material = {digest(r["policy"]): r for r in rows}
            for k, group in population.items():
                archive[k].extend(material[digest(p)] for p in group)
            path = out / f"generation-{i + 1}.json"
            record = dict(
                registry=identity,
                proposals={k: [digest(p) for p in v] for k, v in population.items()},
                elite={
                    k: reduce_record(ranked(group)[0]) for k, group in archive.items()
                },
            )
            if verify_only:
                need(path.is_file(), "missing generation")
            persist(path, record)
            status("generation_complete", generation=i + 1)
    finally:
        if trainer:
            trainer.shutdown()
    fitted = {k: ranked(group)[0] for k, group in archive.items()}
    if verify_only:
        need((out / "fit-lock.json").is_file(), "unfrozen validation")
    persist(out / "fit-lock.json", {k: reduce_record(r) for k, r in fitted.items()})
    for stage, skip in [("development", config["fit"][2]), ("review", 0)]:
        if stage == "review":
            need((out / "selection.json").is_file(), "unsealed review")
        status(stage)
        executor = pool(stage)
        try:
            results = panel(
                executor,
                out,
                identity,
                [v["policy"] for v in fitted.values()],
                stage,
                plan,
                skip,
            )
        finally:
            if executor:
                executor.shutdown()
        by_id = {digest(r["policy"]): r for r in results}
        cases = {k: by_id[digest(v["policy"])] for k, v in fitted.items()}
        folds[stage] = {k: reduce_record(v) for k, v in cases.items()}
        if stage == "development":
            for key, row in cases.items():
                for clock, day in row["arms"].items():
                    prefix = fitted[key]["arms"][clock]
                    need(
                        day["dates"][skip] == config["validation_from"],
                        "bad validation boundary",
                    )
                    for field in (
                        "dates",
                        "log_returns",
                        "decision_lots",
                        "active",
                        "long",
                        "short",
                    ):
                        need(
                            day[field][:skip] == prefix[field],
                            "fit prefix changed " + field,
                        )
            selected = screen(cases, settings)
            decision = dict(
                selected=selected,
                validation=folds[stage],
                registry=identity,
                allow_paper=False,
            )
            if verify_only:
                need((out / "selection.json").is_file(), "missing selection")
            persist(out / "selection.json", decision)
            for k, r in cases.items():
                if verify_only:
                    need(
                        (out / "models" / (k + ".json")).is_file(),
                        "missing trained policy",
                    )
                persist(out / "models" / (k + ".json"), r["policy"])
    report = dict(
        registry=identity,
        selected=selected,
        training={k: reduce_record(v) for k, v in fitted.items()},
        validation=folds["development"],
        retrospective=folds["review"],
        fit_replays=sum(map(len, archive.values())),
        clocks=config["clocks"],
        strategy_io="numeric observations to target initial margin only",
        financial_admission=False,
        trading_orders=0,
        uses_2026=False,
    )
    if verify_only:
        need((out / "report.json").is_file(), "missing report")
    persist(out / "report.json", report)
    status("complete", selected=selected)
    return report


def setup():
    from stockagent.models.futures_account_policy import is_futures_account_policy_packet
    need(callable(is_futures_account_policy_packet),"missing account execution dependency")
    need(sha256_file(POLICY) == PIN, "configuration drift")
    config = read(POLICY)
    need(
        os.environ["CONTAINER_ID"] == config["instance"]
        and os.environ.get("CUDA_VISIBLE_DEVICES") == "",
        "numerical CPU study requires the enrolled host",
    )
    repo = Path("/root/stockAgent")
    os.chdir(repo / config["data_root"])
    policy = ROOT / "configs/research/tw_aqrs_20261221.json"
    plan = read(source.checked(policy, config["tape_policy"]))
    need(
        plan["capital_twd"] == 10000000
        and plan["margin_l1"] == config["search"]["cap"],
        "account contract",
    )
    plan["periods"].update(
        fit=config["fit"], development=config["development"], review=config["review"]
    )
    plan["validation_start"] = config["validation_from"]
    plan["periods"]["pilot"] = config["fit"]
    files = {}
    for p in [
        ROOT / "scripts/run_rsi_trading.py",
        POLICY,
        policy,
        *ROOT.glob("stockagent/**/*.py"),
        *ROOT.glob("downloader/**/*.py"),
    ]:
        files[str(p.relative_to(ROOT))] = sha256_file(p)
    for layout in config["designs"].values():
        check_layout(layout)
    need(
        not any(
            k.startswith(("openai", "stockagent.research.rsi.astra"))
            for k in sys.modules
        ),
        "unexpected model service",
    )
    spec = dict(
        policy=PIN,
        code=files,
        python=sys.version.split()[0],
        torch=str(torch.__version__),
        numpy=str(np.__version__),
        input=plan["slices"],
        capital=plan["capital_twd"],
        market_manifest=plan["manifest"],
        abi="numeric-only-1",
    )
    return config, plan, repo / config["artifacts"], spec


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("step", choices=["plan", "run", "audit", "replay"])
    p.add_argument("--expected")
    args = p.parse_args()
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    os.umask(0o077)
    cfg, plan, out, registry = setup()
    identity = digest(registry)
    if args.step == "plan":
        prepare(plan, "fit", cfg)
        for clock,market in _MARKETS.items():
            # Exercise the full integer account path, including lazy dependencies,
            # before any fitted candidate or output directory can be created.
            probe=source.replay(market,"cash.raw.reverse.direction",plan)
            print("reference",clock,probe["lots_sha"],probe["held_days"],flush=True)
        print(identity)
        return
    need(args.expected == identity, "wrong source release")
    out.mkdir(parents=True, exist_ok=True)
    with (out / "owner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.step != "run":
            need((out / "study.json").exists(), "missing run")
        persist(out / "study.json", registry)
        if args.step == "replay":
            selection = read(out / "selection.json")
            report = read(out / "report.json")
            need(
                report["registry"] == selection["registry"] == identity, "wrong review"
            )
            checks = {}
            for stage, key in (
                ("development", "validation"),
                ("review", "retrospective"),
            ):
                prepare(plan, stage, cfg)
                for k, model in cfg["designs"].items():
                    trained = NumericPolicy.unpack(read(out / "models" / (k + ".json")))
                    need(trained.layout == model, "topology drift")
                    ref = report[key][k]
                    saved = read(out / stage / (ref["policy_id"] + ".json"))["record"]
                    need(
                        ref["evidence"] == digest(saved)
                        and digest(trained.pack()) == ref["policy_id"],
                        "wrong model",
                    )
                    for clock, book in _MARKETS.items():
                        need(
                            execute(trained, book) == saved["arms"][clock],
                            "serialized replay differs",
                        )
                        checks[f"{stage}/{k}/{clock}"] = len(
                            saved["arms"][clock]["dates"]
                        )
            print(
                json.dumps(
                    dict(
                        exact=checks,
                        claim="unchanged stored numeric models",
                        no_orders=True,
                    )
                )
            )
        else:
            result = sequence(
                cfg, plan, out, identity, verify_only=args.step == "audit"
            )
            print(
                json.dumps(
                    dict(
                        identity=identity,
                        selected=result["selected"],
                        report=digest(result),
                    )
                )
            )


if __name__ == "__main__":
    main()
