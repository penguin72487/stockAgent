"""Mutable inference reports must never overwrite an admitted research fold."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re

from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from stockagent.live.day_trade_addition import _stable_regular_sha
from stockagent.training.lifecycle import TrainingArtifactLayout

CONTRACT = "model_bound_isolated_formal_history_v1"


def history_target(root: Path, *, market: str, checkpoint: Path,
                   configuration_sha256: str) -> tuple[Path, dict]:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", market):
        raise ValueError("formal history requires a canonical market ID")
    if not re.fullmatch(r"[0-9a-f]{64}", configuration_sha256):
        raise ValueError("formal history requires resolved configuration identity")
    checkpoint = Path(checkpoint).absolute()
    match = re.fullmatch(r"fold_(\d+)", checkpoint.parent.name)
    if checkpoint.name != "checkpoint_best.pt" or match is None:
        raise ValueError("formal history requires the selected canonical fold checkpoint")
    identity = {"contract": CONTRACT, "market": market,
                "checkpoint_sha256": _stable_regular_sha(checkpoint),
                "configuration_sha256": configuration_sha256,
                "fold_id": int(match.group(1))}
    key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    fold = TrainingArtifactLayout(Path(root) / market / key).fold_dir(identity["fold_id"])
    if fold.absolute() != fold.resolve():
        raise ValueError("formal-history report path must not be redirected")
    if fold.resolve() == checkpoint.parent.resolve():
        raise ValueError("formal history must not share the selected model output directory")
    return fold, identity


def prepare_history_target(fold: Path, identity: dict, *, checkpoint: Path) -> Path:
    """Seed a complete original fold, using independent atomic copies.

    No symlink/hardlink can turn a report rewrite into a research-model write.
    Year-only inference retains its originally completed validation. Copying
    metrics alone is insufficient for the canonical completed-fold reader.
    An original completion is copied LAST and proves only its ORIGINAL dates,
    never completion of the newer requested close. The trainer owns updates.
    """
    fold = Path(fold)
    if fold.absolute() != fold.resolve():
        raise ValueError("formal-history report path must not be redirected")
    marker = fold / "inference_source.json"
    if marker.exists():
        if json.loads(marker.read_bytes()) != identity:
            raise ValueError("formal-history model source identity differs")
        if _stable_regular_sha(fold / "checkpoint_best.pt") != identity["checkpoint_sha256"]:
            raise ValueError("formal-history checkpoint differs from its selected source")
        if (fold / "fold_complete.json").is_file():
            return fold.parent
    source = Path(checkpoint).absolute().parent
    if fold.resolve() == source.resolve():
        raise ValueError("report bootstrap cannot replace original model artifacts")
    fold.mkdir(parents=True, exist_ok=True)
    if fold.is_symlink():
        raise ValueError("report fold must not be redirected")
    layout = TrainingArtifactLayout(source.parent)
    members = {path.name for path in layout.required_fold_paths(identity["fold_id"])}
    members.update(("checkpoint_best.pt", "model.pt", "metrics.json", "fold_complete.json"))
    names = sorted(members - {"fold_complete.json"}) + ["fold_complete.json"]
    # Validate ALL original inputs and existing partial-bootstrap members
    # before any copy. Never reset partially generated reports to old values.
    hashes = {name: _stable_regular_sha(source / name) for name in names}
    if hashes["checkpoint_best.pt"] != identity["checkpoint_sha256"]:
        raise ValueError("selected checkpoint changed before report bootstrap")
    for name in names:
        target = fold / name
        if target.is_symlink() or target.exists() and _stable_regular_sha(target) != hashes[name]:
            raise ValueError("partial report differs from the original validation seed")
    for name in names:
        path = source / name
        expected = hashes[name]
        body = path.read_bytes()
        if hashlib.sha256(body).hexdigest() != expected or _stable_regular_sha(path) != expected:
            raise ValueError("model source changed during report bootstrap")
        if name == "checkpoint_best.pt" and expected != identity["checkpoint_sha256"]:
            raise ValueError("selected checkpoint changed before report bootstrap")
        target = fold / name
        if target.is_symlink():
            raise ValueError("report input must not be redirected")
        atomic_write_bytes(target, body, durable=True)
    if any(_stable_regular_sha(source / name) != hashes[name] for name in names):
        raise ValueError("original validation fold changed during report bootstrap")
    atomic_write_json(marker, identity, durable=True)
    return fold.parent


def completed_history_target(fold: Path, identity: dict) -> bool:
    marker, completion = fold / "inference_source.json", fold / "fold_complete.json"
    if not marker.exists() or not completion.exists():
        return False
    if json.loads(marker.read_bytes()) != identity:
        raise ValueError("completed formal-history source identity differs")
    receipt = json.loads(completion.read_bytes())
    if (receipt.get("status") != "complete" or receipt.get("fold_id") != identity["fold_id"]
            or receipt.get("checkpoint_path") != "checkpoint_best.pt"):
        return False
    if _stable_regular_sha(fold / "checkpoint_best.pt") != identity["checkpoint_sha256"]:
        raise ValueError("completed formal history refers to another checkpoint")
    return True
