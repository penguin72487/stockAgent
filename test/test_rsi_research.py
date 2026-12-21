"""Adversarial fixtures for the prompt-driven research loop."""

from copy import deepcopy
import json
from pathlib import Path

import numpy as np
import pytest

from scripts import run_rsi_research as app
from stockagent.research.rsi import (
    astra,
    discovery as d,
    evidence,
    effects,
    replication as rep,
)
from stockagent.research.rsi.engine import load, put, sha

CFG = load(app.CONFIG)


@pytest.mark.parametrize("family", ["development", "dislocation", "fat_tail"])
def test_shared_work_equals_individual_explicit_pairs(family):
    x, y = evidence.make_batch(family, 112454, 18, CFG["profile"]["days_per_window"])
    assert set(y) == set(range(7))
    for a in (x, x[:, ::-1].copy(), x[:, :, ::-1].copy(), x * 0):
        out = effects.reduce_panel(a)
        assert (
            out == evidence.paired_sums(a) == [effects.reduce_panel([p])[0] for p in a]
        )
    with pytest.raises(ValueError):
        effects.reduce_panel(x[0])
    x[0, 0, 0, 0, 0] = -(10**8)
    with pytest.raises(ValueError):
        effects.reduce_panel(x)


def test_effect_direction_and_matching_axes():
    profit = np.zeros((8, 2, 24))
    for j in range(8):
        profit[j] = 5 * bool(j & 4) - 7 * bool(j & 2) + 13 * bool(j & 1) + np.arange(24)
    r = evidence.contrast_panel(profit)
    assert (r == np.array([5, -7, 13])[:, None, None]).all()
    assert d.predict([[5] * 4, [-7] * 4, [13] * 4], d.START) == 5
    assert d.predict([[5] * 4, [-7] * 4, [1] * 4], d.START) == 4
    assert d.predict([[5] * 4, [-5] * 4, [1] * 4], d.START) == 0
    with pytest.raises(ValueError):
        d.predict([[0] * 4, [None], [0] * 4], d.START)


def test_one_clock_only_is_not_transfer():
    x = [[20, 20, 0, 0], [6, 6, 6, 6], [0] * 4]
    assert d.predict(x, d.START) == 1
    assert d.predict(x, dict(method="clock", floor=3)) == 3
    assert d.predict(x, dict(method="time", floor=3)) == 1
    assert d.predict(x, dict(method="worst", floor=6)) == 0
    assert d.predict(x, dict(method="majority", floor=3)) == 3


def test_blind_challenge_cannot_be_substituted():
    seeds = ["fabc", "cba1"]
    batches = []
    for fam, key in zip(CFG["blind"], seeds, strict=True):
        x, y = evidence.make_batch(fam, int(key, 16), 18, 24)
        rows = evidence.display(evidence.paired_sums(x), 24)
        batches.append(
            dict(
                family=fam,
                rows=rows,
                commitment=sha(["peer", "plan", fam, key, y, rows]),
            )
        )
    challenge = dict(frozen="plan", batches=batches)
    assert len(rep.validate_keys(CFG, "peer", challenge, seeds)) == 2
    with pytest.raises(ValueError):
        rep.validate_keys(CFG, "peer", challenge, seeds[::-1])
    challenge["batches"][0]["rows"][0][0][0] += 1
    with pytest.raises(ValueError):
        rep.validate_keys(CFG, "peer", challenge, seeds)


def test_regime_regression_or_added_false_claim_blocks_upgrade():
    truth = [0, 0, 1, 2]
    a = d.score([0, 0, 1, 0], truth)
    perfect = d.score(truth, truth)
    mistake = d.score([6, 0, 1, 2], truth)
    assert d.improves([perfect, perfect], [a, a], 2)
    assert not d.improves([perfect, mistake], [a, a], 1)
    assert not d.improves([perfect, a], [a, a], 2)
    assert not d.improves([perfect, perfect], [perfect, perfect], 1)


def test_stale_method_or_model_activity_cannot_pass_as_success():
    p = d.initial(CFG)
    for bad in (
        dict(p, run="shell"),
        dict(p, rule={"method": "opaque", "floor": 1}),
        dict(p, prompt="bad\ncommand"),
    ):
        with pytest.raises(ValueError):
            d.validate(bad)
    msg = dict(
        type="item.completed", item=dict(type="agent_message", text='{"picks":[1]}')
    )
    ok = dict(type="turn.completed", usage=dict(input_tokens=5, output_tokens=2))
    stream = lambda items: "\n".join(json.dumps(r) for r in items)
    assert astra.extract(stream([msg, ok]), "model")["tool_calls"] == 0
    for extra in [
        dict(type="item.completed", item=dict(type="command_execution")),
        dict(type="turn.started", model="other"),
        dict(type="error"),
        msg,
    ]:
        with pytest.raises(ValueError):
            astra.extract(stream([msg, extra, ok]), "model")


def test_mutation_reads_only_development_and_keeps_all_revisions():
    start = dict(prompt=d.initial(CFG), rule=d.START, compute="single")
    dev = dict(rows=[[[0] * 4, [0] * 4, [0] * 4]], truth=[0])
    requests = []

    def fake(name, text, schema):
        requests.append(name)
        if name.startswith("mutation"):
            assert (
                "training_cases" in text
                and "truth" in text
                and "sealed_answers" not in text
            )
            return dict(answer=dict(start["prompt"], hypothesis="test " + name))
        return dict(answer={"picks": [1]}, usage={"input_tokens": 1}, seconds=0)

    result = rep.develop(CFG, dev, start, fake)
    assert requests == ["dev-0", "mutation-1", "dev-1", "mutation-2", "dev-2"]
    assert result["versions"][1]["parent"] == sha(result["incumbent"])
    assert result["trained"]["candidates"] == 105
    assert (
        rep.next_program(
            start,
            result,
            {"upgrades": {"prompt": False, "search": False}},
            {"chosen": "single"},
        )
        == start
    )


def test_abstention_and_diagnostic_remain_separate():
    obs = dict(rows=[[1, 1, 0, 0], [0] * 4, [0] * 4])
    out = rep.nominate(obs, dict(rule=d.START))
    assert out["proposal"] == 0 and out["diagnostic"] == 1 and out["exploratory_only"]


def test_cannot_resume_wrong_configuration_or_altered_receipts(tmp_path, monkeypatch):
    folder = tmp_path / "turn1"
    monkeypatch.setattr(app, "BASE", tmp_path)
    assert app.prior_state(CFG)[0] is None
    prior = app.prior_state(CFG)[1]
    next_rule = deepcopy(prior)
    next_rule["rule"] = {"method": "worst", "floor": 1}
    report = dict(next=next_rule, config=app.PIN, financial_admission=False)
    app.immutable(folder / "report.json", report)
    app.immutable(
        folder / "closed.json", dict(receipts=app.history(folder), report=sha(report))
    )
    put(tmp_path / "active.json", dict(turn="turn1", id=sha(report)))
    assert app.prior_state(CFG)[1] == next_rule
    with pytest.raises(ValueError):
        app.immutable(folder / "report.json", dict(report, orders=True))
    put(folder / "report.json", dict(report, financial_admission=True))
    with pytest.raises(ValueError):
        app.prior_state(CFG)


def test_candidate_attestation_fails_when_exactness_or_resource_envelope_changes():
    old = dict(wall=11, peak_kib=10, result="same")
    new = dict(old, wall=1)
    pair = lambda n: [dict(single=old, batch=n)] * 3
    assert d.summarize_profile(pair(new), CFG["admission"])["batch_passed"]
    for bad in (dict(new, result="other"), dict(new, peak_kib=13), dict(new, wall=10)):
        assert not d.summarize_profile(pair(bad), CFG["admission"])["batch_passed"]


def test_order_adapter_rejects_other_fields_and_preserves_values():
    from stockagent.research.rsi.wire import order_only

    obj = {"baseline": {"prompt": d.initial(CFG)}}
    payload = json.dumps(obj, sort_keys=True).encode()
    normalized = json.loads(order_only("manifest.json", payload))
    assert normalized == obj and list(normalized["baseline"]["prompt"]) == list(
        obj["baseline"]["prompt"]
    )
    obj["baseline"]["prompt"]["forbidden"] = True
    with pytest.raises(ValueError, match="wire format"):
        order_only("manifest.json", json.dumps(obj).encode())
    assert order_only("answers.json", payload) == payload


def test_editor_receives_memory_but_evaluated_prompts_do_not():
    emit = app.proposing(lambda tag, q, schema: q, dict(training="prior-summary"))
    assert "prior-summary" in emit("mutation-1", "question", {})
    for name in ("dev-0", "blind-1-incumbent", "blind-1-challenger"):
        assert emit(name, "question", {}) == "question"


def test_restart_prompt_bytes_against_clean_serialization(tmp_path, monkeypatch):
    """Exercise the owner at the JSON boundary, using synthetic CLI replies and no holdout."""
    from stockagent.research.rsi.engine import encode

    spec = dict(
        baseline=dict(prompt=d.initial(CFG), rule=d.START),
        cli="fixture",
        development_memory=None,
    )
    manifest = app.immutable(tmp_path / "manifest.json", spec)
    assert manifest == spec
    source = {"rows": [[[1, 0, 2, 0], [3, 4, 5, 6], [-1, -2, 0, 1]]], "truth": [3]}

    def first(tag, query, schema):
        response = dict(
            answer={"picks": [0]}
            if "picks" in schema["properties"]
            else dict(
                prompt="Check every cell",
                hypothesis="Pooling hides a weak clock",
                style="ranked",
                rule=dict(method="worst", floor=1),
            ),
            usage=dict(input_tokens=2, cached_input_tokens=1, output_tokens=1),
            seconds=0.25,
            request_text=query,
        )
        put(tmp_path / (tag + ".json"), response)
        return json.loads(encode(response))

    def again(tag, query, schema):
        result = load(tmp_path / (tag + ".json"))
        assert result["request_text"].encode() == query.encode()
        return result

    recorded = rep.develop(CFG, source, manifest["baseline"], first)
    assert (
        rep.develop(CFG, source, load(tmp_path / "manifest.json")["baseline"], again)
        == recorded
    )


def test_closed_turn_cost_memory_never_uses_challenge_keys(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "BASE", tmp_path)
    p = tmp_path / "cycle"
    record = dict(
        program=d.initial(CFG),
        quality=d.score([1, 0], [1, 2]),
        compiled_rule=d.score([1, 2], [1, 2]),
    )
    frozen = dict(versions=[record], trained=dict(best={"rule": d.START}))
    put(p / "frozen.json", frozen)
    put(p / "challenge.json", {"not_for_transfer": True})
    report = dict(real_pnl="never-transfer")
    put(p / "report.json", report)
    put(p / "closed.json", dict(receipts=app.history(p), report=sha(report)))
    memory = app.development_memory(dict(turn="cycle", id=sha(report)))
    assert memory["observations"][0]["missed"] == 1
    assert "never-transfer" not in json.dumps(memory)
    assert "not_for_transfer" not in json.dumps(memory)
    assert "prompt" not in json.dumps(memory)


def test_next_turn_round_trip_without_external_services(tmp_path, monkeypatch):
    """Exercise future runs through the owner, with local fixtures standing in for both transports."""
    monkeypatch.setattr(app, "BASE", tmp_path)
    fake_prefix = {"days": 96, "rows": [[1] * 4, [0] * 4, [0] * 4]}
    monkeypatch.setattr(evidence, "prefix", lambda cfg: fake_prefix)
    monkeypatch.setattr(
        evidence, "assess", lambda cfg, key: dict(nomination=key, promotion=False)
    )

    def simulate(tag, query, schema, cli, identity, folder):
        answer = (
            dict(picks=[0] * CFG["dev"])
            if "picks" in schema["properties"]
            else dict(
                prompt="Check both periods",
                hypothesis="Require sign persistence",
                style="table",
                rule=dict(method="clock", floor=2),
            )
        )
        value = dict(
            answer=answer,
            usage=dict(input_tokens=20, output_tokens=5),
            seconds=0.01,
            request_text=query,
            model=CFG["agent"]["model"],
            schema=schema,
            tool_calls=0,
        )
        put(
            folder / "astra" / (tag + ".json"),
            dict(
                request=sha([identity, tag, query, schema, CFG["agent"], cli]),
                payload=value,
                hash=sha(value),
            ),
        )
        return value

    monkeypatch.setattr(
        astra,
        "infer",
        lambda folder, identity, tag, query, schema, cfg, cli: simulate(
            tag, query, schema, cli, identity, folder
        ),
    )

    def peer(target, remote, identity, req):
        if req["step"] == "prepare":
            x, y = evidence.make_batch("development", 7, 18, 24)
            groups = [
                dict(
                    single=dict(wall=1, result="r", peak_kib=1),
                    batch=dict(wall=0.2, result="r", peak_kib=1),
                )
            ]
            return dict(
                profile=d.summarize_profile(groups, CFG["admission"]),
                groups=groups,
                costs=[],
                historical_prefix=fake_prefix,
                chosen="batch",
                development=dict(
                    rows=evidence.display(evidence.paired_sums(x), 24),
                    truth=y,
                    seed="7",
                ),
            )
        seeds = ["10", "11"]
        if req["step"] == "challenge":
            batches = []
            for family, seed in zip(CFG["blind"], seeds, strict=True):
                x, y = evidence.make_batch(family, int(seed, 16), 18, 24)
                rows = evidence.display(evidence.paired_sums(x), 24)
                batches.append(
                    dict(
                        family=family,
                        rows=rows,
                        commitment=sha(
                            [identity, req["frozen"], family, seed, y, rows]
                        ),
                    )
                )
            return dict(frozen=req["frozen"], batches=batches, costs=[])
        if req["step"] == "open":
            return dict(seeds=seeds, sealed_answers=req["sealed_answers"])
        if req["step"] == "review":
            return evidence.assess(CFG, req["diagnostic"])
        assert req["step"] == "finish"
        return dict(report=req["report"], status="closed", financial_promotion=False)

    for gen in ("parent", "child"):
        folder = tmp_path / gen
        ref, prior = app.prior_state(CFG)
        spec = app.immutable(
            folder / "manifest.json",
            dict(
                config=app.PIN,
                turn=gen,
                parent=ref,
                baseline=prior,
                files={},
                cli="fixture",
                development_memory=app.development_memory(ref),
            ),
        )
        app.simulate_archive(
            folder, CFG, spec, read_response=astra.infer, fetch_stage=peer
        )
        verified = app.verify_turn(folder, CFG)
        assert verified["new_calls"] == 0 and not verified["financial_admission"]
        edited = load(folder / "astra/mutation-1.json")["payload"]["request_text"]
        assert ("Prior development" in edited) == (gen == "child")
        assert (
            "Prior development"
            not in load(folder / "astra/blind-0-incumbent.json")["payload"][
                "request_text"
            ]
        )
        put(tmp_path / "active.json", dict(turn=gen, id=verified["verified"]))
