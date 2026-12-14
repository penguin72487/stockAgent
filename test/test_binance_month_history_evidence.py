from dataclasses import replace
import json
import polars as pl
import pytest
from stockagent.data.working_parquet import reference_path
from stockagent.data.partitioned_parquet import _digest
from stockagent.data_sync import binance_month_history as hist
from stockagent.data_sync import binance_restored_months as reader
import test_binance_month_history as cases
import test_binance_restore_scope as f

month = f.month
ZERO = "0" * 64


def check_tree(root):
    return {
        k: (d, mode, None if d else f.digest(raw))
        for k, (d, mode, raw) in f.native.image(root).items()
    }


@pytest.mark.parametrize("schema,kind", [(1, "relocated"), (2, "holes")])
def test_after_full_restore(tmp_path, monkeypatch, month, schema, kind):
    opts = f.options(tmp_path, monkeypatch, schema, True)
    cold = tmp_path / "cold"
    old = tmp_path / "old"
    old.mkdir()
    (old / "kept").write_bytes(b"unchanged")
    pre = f.packed.publish_packed_snapshot(cold, "demo", old, **opts)
    case = cases.prepare(tmp_path / "source", month, kind, 2, retry=True)
    root = case["root"]
    (root / "kept").write_bytes(b"unchanged")
    expected = check_tree(root)
    event = f.publish_next(cold, root, pre, opts, monkeypatch, True)
    requests = (case["target"],)
    state = "candidate_visible"
    scope = reader.scope_digest(event, state, requests)
    admitted = hist.history_digest(
        case["target"], case["initial"], case["updates"], scope=scope
    )
    path = tmp_path / "copy-out"
    path.mkdir(mode=0o700)
    owner = []

    def check():
        owner.append(1)
        assert f.digest((cold / "heads/demo/owner.json").read_bytes()) == event.new_head

    with f.native.guard(cold):
        result = reader.verify_selected(
            cold,
            event,
            path,
            requests,
            state=state,
            expected_scope=scope,
            guard=check,
            build=True,
        )
        history = hist.verify_history(
            **dict(case, root=path, scope=result["scope"]),
            expected_history=admitted,
            guard=check,
        )
    assert len(owner) == 3 + 2 + len(case["updates"])
    assert check_tree(path) == check_tree(root) == expected
    assert result["verified_rows"] == history["final_rows"] == 41760
    assert (
        history["members_decoded"] == 31 and history["updates"][-1]["created"] is False
    )
    assert (
        not result["update_history_replayed"]
        and not history["whole_tree_verified_here"]
    )
    assert (
        history["history"] == admitted
        and result["selected"][0]["ordered_values"]
        == history["target"]["ordered_values"]
    )
    print(
        "FULL",
        json.dumps(
            dict(
                schema=schema,
                kind=kind,
                raw=result["tree"]["logical_bytes"],
                files=result["tree"]["files"],
                history=admitted,
                selection=scope,
                ordered=history["target"]["ordered_values"],
                steps=len(case["updates"]),
                generation_count=history["generations"],
                checks=len(owner),
                decoded=history["members_decoded"],
                verified=history["members_verified"],
            ),
            sort_keys=True,
        ),
    )


def test_binding_rejected_before_source(tmp_path, month):
    case = cases.prepare(tmp_path / "source", month, "working", 2)
    a, b = case["updates"]
    target = case["target"]
    pin = hist.history_digest(target, case["initial"], (a, b), scope=case["scope"])

    def fail(*_):
        pytest.fail("unexpected access")

    for change in [
        dict(target=replace(target, ordered_values=ZERO)),
        dict(scope=ZERO),
        dict(initial=None),
        dict(updates=(b,)),
        dict(updates=(replace(a, attempt="other"), b)),
        dict(updates=(replace(a, reference=b.reference), b)),
        dict(updates=(b, a)),
        dict(updates=(a, a, b)),
    ]:
        with pytest.raises(ValueError):
            cases.run(
                dict(case, **change, read_days=fail), expected_history=pin, guard=fail
            )
    for change in [
        dict(base=True),
        dict(attempt=""),
        dict(reference=a.reference * 1000),
        dict(days=ZERO[:-1]),
    ]:
        with pytest.raises(ValueError):
            replace(a, **change)
    chain = tuple(replace(b, attempt=f"test-{i}") for i in range(65))
    with pytest.raises(ValueError):
        hist.history_digest(target, case["initial"], chain, scope=case["scope"])


@pytest.mark.parametrize(
    "fault,why",
    [
        ("base", "incorrect base"),
        ("omitted", "day batch"),
        ("subset", "transition identity"),
        ("order", "final ordered values"),
        ("old", "older or lexically"),
        ("signed", "same time or ETag"),
        ("repeat", "retry advanced"),
        ("changed", "transition identity"),
        ("prior", "manifest SHA"),
        ("no_commit", "missing commit"),
    ],
)
def test_conflicting_replay(tmp_path, month, fault, why):
    case = cases.prepare(tmp_path / "sample", month, "working", 1, retry=True)
    a, b = case["updates"]
    original = case["read_days"]
    items = original(a.attempt)
    if fault == "base":
        a = replace(a, base=ZERO)
    if fault in ("subset", "omitted", "changed"):
        now = (
            [items[0]]
            if fault != "changed"
            else [items[0].with_columns(volume=pl.lit(12.0)), items[1]]
        )
        case["read_days"] = lambda _: now
        if fault != "omitted":
            a = replace(a, days=f.working_trial.day_batch_sha256(now, **f.SCOPE))
    if fault == "order":
        case["target"] = replace(case["target"], ordered_values=ZERO)
    if fault in ("old", "signed"):
        conflict = (
            month.slice(5 * f.DAY, f.DAY)
            if fault == "old"
            else items[0].with_columns(taker_buy_base_volume=pl.lit(0.0))
        )
        b = replace(b, days=f.working_trial.day_batch_sha256([conflict], **f.SCOPE))
        case["read_days"] = lambda key: (
            [conflict] if key == b.attempt else original(key)
        )
    if fault == "repeat":
        b = replace(b, reference=b.reference + b" ")
        case["target"] = replace(case["target"], reference=f.digest(b.reference))
        reference_path(case["target"].path(case["root"])).write_bytes(b.reference)
    if fault == "prior":
        old = json.loads(case["initial"])
        old["source_sha256"] = ZERO
        case["initial"] = json.dumps(old).encode()
    if fault == "no_commit":
        a = replace(a, reference=case["initial"])
    case["updates"] = (a, b)
    with pytest.raises(ValueError, match=why):
        cases.run(case)


def revise(case, edit):
    path = case["target"].path(case["root"])
    ref = reference_path(path)
    record = json.loads(ref.read_bytes())
    previous = path.parent / record["source_path"]
    manifest = json.loads(previous.read_bytes())
    edit(manifest)
    record["source_identity"] = manifest["source_identity"]
    manifest.pop("manifest_sha256")
    manifest["manifest_sha256"] = _digest(manifest)
    new = previous.with_name("generation_" + manifest["manifest_sha256"] + ".json")
    assert not new.exists()
    data = json.dumps(manifest, sort_keys=True).encode()
    new.write_bytes(data)
    new.chmod(0o444)
    record["source_sha256"] = f.digest(data)
    record["source_path"] = new.relative_to(path.parent).as_posix()
    raw = json.dumps(record, sort_keys=True).encode()
    ref.write_bytes(raw)
    (step,) = case["updates"]
    case["updates"] = (replace(step, reference=raw),)
    case["target"] = replace(
        case["target"], manifest=f.digest(data), reference=f.digest(raw)
    )


@pytest.mark.parametrize(
    "fault,why",
    [
        ("value", "day value"),
        ("base", "transition identity"),
        ("batch", "transition identity"),
        ("shift", "days"),
        ("unrelated", "changed day values"),
    ],
)
def test_matching_outer_control_is_insufficient(tmp_path, month, fault, why):
    case = cases.prepare(tmp_path / "sample", month, "working")

    def edit(m):
        if fault == "value":
            m["members"][0]["values_sha256"] = ZERO
        if fault == "base":
            m["source_identity"]["base_sha256"] = ZERO
        if fault == "batch":
            m["source_identity"]["days_sha256"] = ZERO
        if fault == "shift":
            m["source_identity"]["days"][-1] = 28
        if fault == "unrelated":
            # Replace the corrected member with the original day's valid file.
            prior = json.loads(case["initial"])
            before = json.loads(
                (
                    case["target"].path(case["root"]).parent / prior["source_path"]
                ).read_bytes()
            )
            m["members"][5] = before["members"][5]

    revise(case, edit)
    for method in (False, True):
        with pytest.raises(ValueError, match=why):
            cases.run(case, share=method)


@pytest.mark.parametrize(
    "fault,why",
    [
        ("owner", "owner guard"),
        ("epoch", "input changed"),
        ("root", "private root"),
        ("budget", "decoded month budget"),
        ("side", "ambiguous generation"),
    ],
)
def test_guard_entire_history(tmp_path, month, monkeypatch, fault, why):
    case = cases.prepare(tmp_path / "sample", month, "working")
    logical = case["target"].path(case["root"])
    old = logical.parent / json.loads(case["initial"])["source_path"]
    if fault == "side":
        reference_path(old).write_bytes(b"{}")
    if fault == "budget":
        monkeypatch.setattr(hist, "_MONTH_BYTES", 2 * 1024**2)
    calls = []

    def guard():
        calls.append(True)
        if len(calls) == 3:
            if fault == "owner":
                return False
            if fault == "root":
                case["root"].chmod(0o755)
            if fault == "epoch":
                # Preserve the original. The replacement has identical bytes.
                prior = tmp_path / "preserve"
                old.rename(prior)
                old.write_bytes(prior.read_bytes())
                old.chmod(0o444)

    with pytest.raises(ValueError, match=why):
        cases.run(case, guard=guard)


@pytest.mark.parametrize("field", ["bytes", "path", "sha256", "generation"])
def test_legacy_controls(tmp_path, month, field):
    case = cases.prepare(tmp_path / "sample", month, "relocated", count=1)
    a, b = case["updates"]
    item = json.loads(a.reference)
    item["preserved_legacy"][field] = dict(
        bytes=True, path="unexpected", sha256=ZERO, generation=[0]
    )[field]
    case["updates"] = (replace(a, reference=json.dumps(item).encode()), b)
    with pytest.raises(ValueError, match="legacy"):
        cases.run(case)
