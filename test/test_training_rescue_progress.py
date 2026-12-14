"""Local in-memory recovery evidence. Never import a model or start a worker."""

from collections import Counter
from copy import deepcopy
import hashlib
import io
import json

import pytest

from stockagent.training_rescue_progress import assess_progress
from stockagent.training_rescue_worker import CONTRACT, digest

SPEC = dict(contract=CONTRACT, run_id="test", world_size=2, global_batch=16)
A = "train_2019_2020/checkpoint_last.pt"
B = "train_2021_2022/checkpoint_last.pt"
C = "train_2023/checkpoint_last.pt"


def curve(group):
    return group.rsplit("/", 1)[0] + "/epoch_curve.jsonl"


def line(epoch):
    return json.dumps(dict(epoch=epoch, value=0.5)).encode() + b"\n"


class Sample:
    def __init__(self):
        self.objects = {}
        self.reads = Counter()

    def inventory(self, groups, *, spec=SPEC, replace=None):
        files = []
        proofs = {}

        def add(name, data):
            body = (replace or {}).get(name, data)
            key = hashlib.sha256(body).hexdigest()
            self.objects[key] = body
            files.append(dict(relative=name, bytes=len(body), sha256=key, mode=384))

        for name, epoch in groups.items():
            proofs[name] = dict(
                full_optimizer_state=True,
                world_size=2,
                global_batch=16,
                epoch=epoch,
                semantic_manifest_sha256=digest(name),
                signature=[3, 6, 7],
            )
            add(name, f"test checkpoint {name}:{epoch}".encode())
            add(curve(name), b"".join(line(n) for n in range(1, epoch + 1)))
        return dict(
            contract=CONTRACT,
            spec_sha256=digest(spec),
            files=files,
            context_sha256=digest(files),
            checkpoints=proofs,
        )

    def open(self, row):
        self.reads[row["sha256"]] += 1
        return io.BytesIO(self.objects[row["sha256"]])


@pytest.fixture
def sample():
    return Sample()


def test_observe_multiple_groups_once_per_distinct_curve(sample):
    before = sample.inventory({A: 1, B: 3})
    prior = sample.inventory({A: 2, B: 3})
    now = sample.inventory({A: 3, B: 3})
    now["checkpoints"][B]["signature"] = [4, 8, 9]
    result = assess_progress(
        SPEC, now, baseline=before, previous=prior, open_curve=sample.open
    )
    assert result["progress_from_baseline"] and result["advanced_groups"] == [A]
    assert result["distinct_curves"] == 3 and sum(sample.reads.values()) == 3
    assert all(x == 1 for x in sample.reads.values())
    assert result["curve_bytes"] == sum(len(sample.objects[k]) for k in sample.reads)
    assert not result["dispatch_authorized"] and not result["training_complete"]


def test_retention_not_recovery(sample):
    old = sample.inventory({A: 1})
    new = sample.inventory({A: 3})
    for options in ({}, {"previous": old}, {"baseline": new}):
        assert not assess_progress(SPEC, new, open_curve=sample.open, **options)[
            "progress_from_baseline"
        ]


def test_unanchored_group_does_not_qualify(sample):
    old = sample.inventory({A: 1})
    for epoch in (1, 2):
        result = assess_progress(
            SPEC,
            sample.inventory({A: epoch, C: 3}),
            baseline=old,
            open_curve=sample.open,
        )
        assert result["unbound_groups"] == [C] and not result["progress_from_baseline"]


def test_bound_addition_requires_original_group_progress(sample):
    spec = dict(SPEC, checkpoint_manifests={C: digest(C)})
    for epoch in (1, 2):
        result = assess_progress(
            spec,
            sample.inventory({A: epoch, C: 1}, spec=spec),
            baseline=sample.inventory({A: 1}, spec=spec),
            open_curve=sample.open,
        )
        assert result["unbound_groups"] == [] and result["progress_from_baseline"] == (
            epoch == 2
        )


def test_source_revision_requires_verified_original_spec(sample):
    spec = dict(SPEC, input_recipe_revision_sha256="a" * 64)
    old = sample.inventory({A: 1})
    new = sample.inventory({A: 2}, spec=spec)
    kwargs = dict(open_curve=sample.open, baseline=old, previous=deepcopy(old))
    with pytest.raises(ValueError):
        assess_progress(spec, new, **kwargs)
    assert assess_progress(spec, new, source_spec_sha256=digest(SPEC), **kwargs)[
        "progress_from_baseline"
    ]
    kwargs["previous"]["checkpoints"][A]["signature"].append(5)
    with pytest.raises(ValueError):
        assess_progress(spec, new, source_spec_sha256=digest(SPEC), **kwargs)


@pytest.mark.parametrize(
    "field,bad",
    [
        ("world_size", 3),
        ("world_size", True),
        ("global_batch", 8),
        ("global_batch", 16.0),
        ("full_optimizer_state", False),
        ("full_optimizer_state", 1),
        ("epoch", True),
        ("epoch", -1),
        ("epoch", 3.0),
        ("epoch", 2),
        ("semantic_manifest_sha256", "c" * 64),
        ("semantic_manifest_sha256", "invalid"),
    ],
)
def test_one_bad_group_blocks_apparent_progress(sample, field, bad):
    old = sample.inventory({A: 1, B: 3})
    current = sample.inventory({A: 2, B: 3})
    current["checkpoints"][B][field] = bad
    with pytest.raises(ValueError):
        assess_progress(SPEC, current, open_curve=sample.open, baseline=old)


@pytest.mark.parametrize("groups", [{A: 4}, {A: 4, B: 1}, {B: 3}, {C: 4}, {}])
def test_missing_or_regressed_groups(sample, groups):
    with pytest.raises(ValueError):
        assess_progress(
            SPEC,
            sample.inventory(groups),
            open_curve=sample.open,
            baseline=sample.inventory({A: 1, B: 2}),
            previous=sample.inventory({A: 3, B: 3}),
        )


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"\n",
        line(1) + line(3),
        line(3),
        line(2) + line(1) + line(3),
        line(1) + line(1) + line(2) + line(3),
        line(1) + line(2),
        line(1) + line(2) + line(3) + line(4),
        b'{"epoch":1,"epoch":1}\n' + line(2) + line(3),
        line(True) + line(2) + line(3),
        line("1") + line(2) + line(3),
        line(0) + line(1) + line(2) + line(3),
        line(1).replace(b"0.5", b"0.6") + line(2) + line(3),
        b'{"epoch":1,"v":NaN}\n' + line(2) + line(3),
    ],
)
def test_curve_faults_and_prefix(sample, raw):
    with pytest.raises(ValueError):
        assess_progress(
            SPEC,
            sample.inventory({A: 3}, replace={curve(A): raw}),
            baseline=sample.inventory({A: 1}),
            open_curve=sample.open,
        )


def test_same_epoch_tamper_and_no_advance_with_same_bytes(sample):
    old = sample.inventory({A: 1})
    original = sample.objects[old["files"][0]["sha256"]]
    for n, body in [(1, b"edited"), (2, original)]:
        with pytest.raises(ValueError):
            assess_progress(
                SPEC,
                sample.inventory({A: n}, replace={A: body}),
                baseline=old,
                open_curve=sample.open,
            )


def test_canonical_prefix_and_zero_origin(sample):
    old = sample.inventory({A: 0}, replace={curve(A): line(0)})
    new = sample.inventory(
        {A: 1}, replace={curve(A): b'{"value":0.5,"epoch":0}\n' + line(1)}
    )
    assert assess_progress(SPEC, new, baseline=old, open_curve=sample.open)[
        "progress_from_baseline"
    ]


@pytest.mark.parametrize(
    "issue",
    [
        "hash",
        "curve_bytes",
        "spec",
        "context",
        "copy",
        "extra",
        "missing",
        "curve",
        "member",
        "unsafe",
        "scope",
        "contract",
        "bool",
        "size",
    ],
)
def test_boundaries(sample, issue):
    new = sample.inventory({A: 2})
    rows = new["files"]
    if issue == "hash":
        rows[1]["sha256"] = "INVALID"
    if issue == "curve_bytes":
        sample.objects[rows[1]["sha256"]] = line(1) + line(2).replace(b"0.5", b"0.1")
    if issue == "spec":
        new["spec_sha256"] = "f" * 64
    if issue == "copy":
        rows.append(rows[0])
    if issue == "extra":
        rows.append(dict(rows[0], relative=C))
    if issue == "missing":
        rows.pop(0)
    if issue == "curve":
        rows.pop()
    if issue == "member":
        rows[0]["relative"] = B
    if issue == "unsafe":
        rows[0]["relative"] = "../a.pt"
    if issue == "scope":
        new["checkpoints"] = {}
    if issue == "contract":
        new["contract"] = "other"
    if issue == "bool":
        rows[0]["bytes"] = True
    if issue == "size":
        rows[0]["bytes"] = 4 * 1024**3
    new["context_sha256"] = digest(rows) if issue != "context" else "e" * 64
    with pytest.raises(ValueError):
        assess_progress(SPEC, new, open_curve=sample.open)
