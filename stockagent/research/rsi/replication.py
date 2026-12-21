"""One bounded prompt-to-evidence cycle. The policy never sees the blind scoring keys."""

from __future__ import annotations
import time
from . import discovery as d, evidence, astra
from .engine import sha, require


def develop(config, data, baseline, infer):
    inputs, labels = data["rows"], data["truth"]
    rule_search = d.train_rules(inputs, labels, baseline["rule"])
    versions = [baseline["prompt"]]
    evaluations = []
    errors = []
    for i in range(config["agent"]["mutations"] + 1):
        if i:
            mutation = astra.mutation(evaluations, errors, i)
            version = d.validate(
                infer(f"mutation-{i}", mutation, astra.DESIGN)["answer"]
            )
            versions.append(version)
        program = versions[i]
        result = infer(
            f"dev-{i}", d.prompt_for(program, inputs), astra.template(len(labels))
        )
        picks = result["answer"]["picks"]
        quality = d.score(picks, labels)
        errors = d.critique(inputs, picks, labels)
        deterministic = d.score([d.predict(x, program["rule"]) for x in inputs], labels)
        evaluations.append(
            dict(
                program=program,
                parent=sha(versions[i - 1]) if i else None,
                quality=quality,
                compiled_rule=deterministic,
                usage=result["usage"],
                seconds=result["seconds"],
            )
        )

    def key(i):
        r = evaluations[i]
        return (
            d.utility(r["quality"]),
            d.utility(r["compiled_rule"]),
            -r["usage"]["input_tokens"],
        )

    nominee = max(range(1, len(versions)), key=key)
    return dict(
        incumbent=versions[0],
        selection=nominee,
        challenger=versions[nominee],
        trained=rule_search,
        versions=evaluations,
        chosen_rule=versions[nominee]["rule"],
    )


def answer(batches, frozen, prior, infer):
    answers = []
    for i, batch in enumerate(batches):
        data = batch["rows"]
        arms = {}
        order = ["incumbent", "challenger"]
        if i % 2:
            order.reverse()
        for name in order:
            prog = frozen[name]
            reply = infer(
                f"blind-{i}-{name}", d.prompt_for(prog, data), astra.template(len(data))
            )
            usage = reply["usage"]
            arms[name] = dict(
                picks=reply["answer"]["picks"],
                tokens=usage["input_tokens"] + usage["output_tokens"],
                seconds=reply["seconds"],
            )
        for nm, rule in [
            ("fixed", d.START),
            ("previous", prior["rule"]),
            ("search", frozen["trained"]["best"]["rule"]),
            ("compiled", frozen["chosen_rule"]),
        ]:
            start = time.perf_counter()
            choices = [d.predict(row, rule) for row in data]
            arms[nm] = dict(
                picks=choices, seconds=time.perf_counter() - start, tokens=0
            )
        answers.append(arms)
    return answers


def validate_keys(cfg, identity, challenge, keys):
    require(
        [b["family"] for b in challenge["batches"]] == cfg["blind"]
        and len(set(keys)) == len(cfg["blind"]),
        "reused or missing blind cohort",
    )
    gold = []
    for b, key in zip(challenge["batches"], keys, strict=True):
        n = cfg["per_blind"]
        days = cfg["profile"]["days_per_window"]
        sample, y = evidence.make_batch(b["family"], int(key, 16), n, days)
        rows = evidence.display(evidence.paired_sums(sample), days)
        require(
            rows == b["rows"]
            and b["commitment"]
            == sha([identity, challenge["frozen"], b["family"], key, y, rows]),
            "unverified answers",
        )
        gold.append(y)
    return gold


def judge(cfg, answers, truth):
    require(len(answers) == len(truth) == len(cfg["blind"]), "unpaired evidence")
    scores = {}
    for method in (
        "fixed",
        "previous",
        "search",
        "compiled",
        "incumbent",
        "challenger",
    ):
        rows = [a[method] for a in answers]
        scores[method] = dict(
            score=d.score([x for r in rows for x in r["picks"]], sum(truth, [])),
            strata=[d.score(r["picks"], y) for r, y in zip(rows, truth, strict=True)],
            tokens=sum(r["tokens"] for r in rows),
            seconds=sum(r["seconds"] for r in rows),
        )

    def better(a, b):
        return d.improves(
            scores[a]["strata"],
            scores[b]["strata"],
            cfg["admission"]["min_correct_gain"],
        )

    # The algorithmic search and the prompt are separate, predeclared hypotheses.
    # A post-hoc choice of a winning language-rule variant is not part of promotion.
    decisions = dict(
        prompt=better("challenger", "incumbent"),
        search=better("search", "previous") and better("search", "fixed"),
        compiled_exceeds_search=better("compiled", "search"),
    )
    return dict(scores=scores, upgrades=decisions, frontier=d.frontier(scores))


def next_program(prior, frozen, decision, prepared):
    gates = decision["upgrades"]
    return dict(
        prompt=frozen["challenger"] if gates["prompt"] else prior["prompt"],
        rule=frozen["trained"]["best"]["rule"] if gates["search"] else prior["rule"],
        compute=prepared["chosen"],
    )


def nominate(prefix, program):
    # All clocks are mandatory. Preserve abstention, and nominate a labelled diagnostic
    # even when the evidence cannot warrant a directional claim.
    selected = d.predict(prefix["rows"], program["rule"])
    diagnostic = selected or d.predict(prefix["rows"], dict(method="mean", floor=0))
    return dict(
        proposal=selected,
        diagnostic=diagnostic,
        exploratory_only=True,
        window=prefix,
        rule=program["rule"],
    )
