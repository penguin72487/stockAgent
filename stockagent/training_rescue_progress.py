"""Compare previously authenticated training-rescue inventories without loading a model.

The caller owns the spec, immutable D commit and original generation checks.
This layer never connects to a worker, writes a receipt or grants a lease.
Curve inputs come from the caller's verified object reader, never a job path.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import PurePosixPath

from stockagent.training_rescue_worker import CONTRACT, HASH, digest, relative


def _check(value, message):
    if not value:
        raise ValueError(message)


def _uint(value, minimum=0):
    return type(value) is int and value >= minimum


def _sha(value):
    return isinstance(value, str) and HASH.fullmatch(value) is not None


def _members(spec, inventory):
    _check(
        isinstance(inventory, dict) and inventory.get("contract") == CONTRACT,
        "rescue contract",
    )
    rows = inventory.get("files")
    _check(
        isinstance(rows, list)
        and 0 < len(rows) <= 2048
        and digest(rows) == inventory.get("context_sha256"),
        "inventory identity",
    )
    members = {}
    total = 0
    for row in rows:
        _check(
            isinstance(row, dict) and isinstance(row.get("relative"), str),
            "invalid member",
        )
        name = relative(row["relative"])
        _check(
            name not in members and _uint(row.get("bytes")) and _sha(row.get("sha256")),
            "invalid member evidence",
        )
        total += row["bytes"]
        members[name] = row
    _check(total <= 4 * 1024**3, "recovery context exceeds capture limit")
    groups = inventory.get("checkpoints")
    _check(
        isinstance(groups, dict)
        and bool(groups)
        and set(groups)
        == {
            name for name in members if PurePosixPath(name).name == "checkpoint_last.pt"
        },
        "checkpoint inventory coverage",
    )
    declared = spec.get("checkpoint_manifests", {})
    _check(isinstance(declared, dict), "manifest bindings")
    result = {}
    for name, proof in groups.items():
        path = PurePosixPath(name)
        curve = str(path.with_name("epoch_curve.jsonl"))
        _check(
            len(path.parts) == 2
            and path.parent.name.startswith("train_")
            and len(path.parent.name) > 6
            and curve in members
            and members[name]["bytes"] > 0,
            "checkpoint group membership",
        )
        _check(
            isinstance(proof, dict)
            and proof.get("full_optimizer_state") is True
            and _uint(proof.get("epoch")),
            "full optimizer checkpoint required",
        )
        for field in ("world_size", "global_batch"):
            _check(
                _uint(proof.get(field), 1) and proof[field] == spec[field],
                "checkpoint topology differs",
            )
        semantic = proof.get("semantic_manifest_sha256")
        _check(
            _sha(semantic) and (name not in declared or declared[name] == semantic),
            "checkpoint trajectory differs",
        )
        result[name] = (
            proof["epoch"],
            semantic,
            members[name]["sha256"],
            members[curve],
        )
    return result


def _unique(items):
    obj = dict(items)
    _check(len(obj) == len(items), "ambiguous curve row")
    return obj


def _curve(row, endpoints, open_curve):
    """Read each distinct curve once. Compare complete canonical row prefixes."""
    tail = None
    size = 0
    raw_sha = hashlib.sha256()
    history = hashlib.sha256()
    cuts = {}
    with open_curve(row) as stream:
        while True:
            raw = stream.readline(4 * 1024**2 + 1)
            if not raw:
                break
            size += len(raw)
            _check(
                len(raw) <= 4 * 1024**2 and size <= row["bytes"],
                "oversized curve row or stream",
            )
            raw_sha.update(raw)
            if not raw.strip():
                continue
            item = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
            _check(isinstance(item, dict) and _uint(item.get("epoch")), "invalid epoch")
            epoch = item["epoch"]
            _check(
                epoch in (0, 1) if tail is None else epoch == tail + 1,
                "curve gap, duplicate or reversal",
            )
            history.update(bytes.fromhex(digest(item)))
            tail = epoch
            if epoch in endpoints:
                cuts[epoch] = history.hexdigest()
    _check(
        size == row["bytes"] and raw_sha.hexdigest() == row["sha256"],
        "curve bytes differ",
    )
    _check(tail is not None, "missing curve rows")
    return tail, cuts


def assess_progress(
    spec, current, *, open_curve, previous=None, baseline=None, source_spec_sha256=None
):
    """Measure evolution using D-verified membership, not a running/complete flag.

    baseline is the plan's original checkpoint. previous is the last preserved
    checkpoint. An approved input recipe may use an authenticated earlier spec
    for the source. Only a group present in the original baseline can advance it.
    """
    _check(
        isinstance(spec, dict)
        and spec.get("contract") == CONTRACT
        and all(_uint(spec.get(k), 1) for k in ("world_size", "global_batch")),
        "invalid rescue spec",
    )
    active = digest(spec)
    _check(
        isinstance(current, dict) and current.get("spec_sha256") == active,
        "wrong current spec",
    )
    origin = active if source_spec_sha256 is None else source_spec_sha256
    _check(_sha(origin), "wrong baseline spec")
    old = []
    for archive in (baseline, previous):
        if archive is not None:
            # A prior head can be the original commit during the first target poll.
            same_baseline = baseline is not None and (
                archive is baseline
                or (origin != active and digest(archive) == digest(baseline))
            )
            expected = origin if same_baseline else active
            _check(
                isinstance(archive, dict) and archive.get("spec_sha256") == expected,
                "wrong historical spec",
            )
            old.append(_members(spec, archive))
    now = _members(spec, current)
    frames = [*old, now]
    endpoints = {entry[0] for frame in frames for entry in frame.values()}
    curves = {}
    for frame in frames:
        for epoch, _, _, row in frame.values():
            key = (row["sha256"], row["bytes"])
            if key not in curves:
                curves[key] = _curve(row, endpoints, open_curve)
            _check(curves[key][0] == epoch, "curve and checkpoint epochs differ")

    def prefix(row, epoch):
        return curves[row["sha256"], row["bytes"]][1].get(epoch)

    for prev, nxt in zip(frames, frames[1:]):
        _check(prev.keys() <= nxt.keys(), "previously preserved group is missing")
        for name, (epoch, manifest, sha, curve) in prev.items():
            later, identity, new_sha, new_curve = nxt[name]
            _check(identity == manifest, "group semantic manifest changed")
            _check(later >= epoch, "checkpoint regressed")
            _check(
                (later == epoch) == (sha == new_sha),
                "checkpoint bytes contradict epoch change",
            )
            _check(
                prefix(new_curve, epoch) == prefix(curve, epoch),
                "prior epoch curve differs",
            )
    advanced = []
    unbound = []
    if baseline is not None:
        advanced = sorted(k for k, v in old[0].items() if now[k][0] > v[0])
        unbound = sorted(
            now.keys() - old[0].keys() - spec.get("checkpoint_manifests", {}).keys()
        )
    return dict(
        schema=1,
        scope="checkpoint_continuity",
        groups=len(now),
        distinct_curves=len(curves),
        curve_bytes=sum(k[1] for k in curves),
        context_sha256=current["context_sha256"],
        baseline_context_sha256=baseline["context_sha256"]
        if baseline is not None
        else None,
        advanced_groups=advanced,
        unbound_groups=unbound,
        progress_from_baseline=bool(advanced and not unbound),
        training_complete=False,
        dispatch_authorized=False,
    )
