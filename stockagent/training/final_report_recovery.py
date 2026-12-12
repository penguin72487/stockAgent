"""Resume a converged single-fold account after a recognized report compiler failure."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shutil

import numpy as np
import torch

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.training.runtime import load_checkpoint


_GUARD_FAILURE = re.compile(r"Distributed phase 'final_fold_artifacts' failed(?: on rank 0)?: FailOnRecompileLimitHit:")


def _read(path):
    return json.loads(path.read_bytes())


def _same_state(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, torch.Tensor):
        return a.dtype == b.dtype and a.shape == b.shape and torch.equal(a,b)
    if isinstance(a, np.ndarray):
        return a.dtype == b.dtype and a.shape == b.shape and np.array_equal(a,b,equal_nan=True)
    if isinstance(a, Mapping):
        return a.keys() == b.keys() and all(_same_state(a[k],b[k]) for k in a)
    if isinstance(a, (tuple,list)):
        return len(a)==len(b) and all(_same_state(x,y) for x,y in zip(a,b,strict=True))
    return a == b


def _terminal_failure(root, fold_id, epoch_cap):
    progress_file = root/"progress.json"
    if not progress_file.is_file():
        return None
    progress = _read(progress_file)
    failure = progress.get("failure") or {}
    fold = progress.get("fold") or {}
    if (progress.get("state") != "failed" or failure.get("type") != "RuntimeError"
            or not _GUARD_FAILURE.match(str(failure.get("message")))
            or fold.get("selected_ids") != [fold_id] or fold.get("id") != fold_id
            or fold.get("completed_ids") != []):
        return None
    group = (progress.get("group") or {}).get("name")
    if not isinstance(group,str) or not re.fullmatch(r"train_(?:\d{4}-)*\d{4}",group):
        raise ValueError("final-report recovery needs one original training group")
    path = root/group/"checkpoint_last.pt"
    curve = root/group/"epoch_curve.jsonl"
    best = root/f"fold_{fold_id:02}"/"checkpoint_best.pt"
    ck = load_checkpoint(path)
    epoch = ck["epoch"]
    patience, stale = ck["early_stop_patience"], ck["no_improve_epochs"]
    if not (type(epoch) is int and 1 <= epoch <= epoch_cap and (epoch == epoch_cap or 0 < patience <= stale)):
        raise ValueError("last checkpoint still has optimizer work to do")
    if not all(k in ck for k in ("model_state_dict","optimizer_state_dict","rng_state","experiment_manifest")):
        raise ValueError("incomplete terminal optimizer checkpoint")
    loss = [json.loads(line) for line in curve.read_bytes().splitlines()]
    if (len(loss) != epoch or any(row["epoch"]!=n for n,row in enumerate(loss,1))
            or loss[-1].get("no_improve")!=stale or (progress.get("epoch") or {}).get("current")!=epoch
            or not best.is_file() or not best.stat().st_size):
        raise ValueError("terminal checkpoint, curve, best weights and progress disagree")
    return dict(group=group,fold=fold_id,epoch=epoch,no_improve=stale,patience=patience,
                original_failure=failure,curve_sha256=sha256_file(curve),best_sha256=sha256_file(best),
                last_sha256=sha256_file(path),manifest_sha256=sha256_file(root/"run_manifest.json"))


def _verify_restored(root, archive, evidence):
    fold_id, group = evidence["fold"], root/evidence["group"]
    fold = root/f"fold_{fold_id:02}"
    end = _read(root/"progress.json")
    completion = _read(fold/"fold_complete.json")
    if (end["state"]!="complete" or end["fold"]["completed_ids"]!=[fold_id]
            or completion.get("status")!="complete" or completion.get("fold_id")!=fold_id):
        raise ValueError("report replay did not complete the original fold")
    for name,key in ((group/"epoch_curve.jsonl","curve_sha256"),(fold/"checkpoint_best.pt","best_sha256"),
                     (archive/"checkpoint_last.pt","last_sha256")):
        if sha256_file(name)!=evidence[key]:
            raise ValueError(f"report replay changed original evidence: {name}")
    if not _same_state(load_checkpoint(archive/"checkpoint_last.pt"),load_checkpoint(group/"checkpoint_last.pt")):
        raise ValueError("report replay changed the terminal training state")
    return dict(terminal_state_equal=True,fold_marker_sha256=sha256_file(fold/"fold_complete.json"),
                restored_last_sha256=sha256_file(group/"checkpoint_last.pt"))


def verify_final_report_recovery(root: Path, release_digest: str):
    """Reconcile a completed replay even when its owner restarted during verification."""
    if re.fullmatch("[a-f0-9]{64}",release_digest) is None:
        raise ValueError("a pinned source release is required")
    archive = root/"report_recovery"/release_digest
    receipt = archive/"attempt.json"
    if not receipt.is_file():
        return None
    proof = _read(receipt)
    if proof["release_sha256"]!=release_digest:
        raise ValueError("recovery attempt belongs to another release")
    restored = _verify_restored(root,archive,proof["original"])
    if proof["state"]!="verified":
        proof.update(**restored,state="verified",verified_at=datetime.now(timezone.utc).isoformat())
        atomic_write_json(receipt,proof)
    return proof


def run_with_final_report_recovery(command: Sequence[str], *, root: Path, fold_id: int, epoch_cap: int,
                                   release_digest: str, launch: Callable[[Sequence[str]], int]) -> int:
    """Use the existing launcher and lease. One recovery attempt per source generation.

    A stopped optimizer and its curve must agree before changing the launch
    flag to resume. An interrupted verification can be finished idempotently.
    Other training, accounting and report errors retain their original status.
    """
    if re.fullmatch("[a-f0-9]{64}",release_digest) is None or sum(c in {"--no-resume","--resume"} for c in command)!=1:
        raise ValueError("a pinned source and an explicit resume policy are required")
    archive = root/"report_recovery"/release_digest
    receipt = archive/"attempt.json"
    if receipt.exists():
        proof = _read(receipt)
        if proof["release_sha256"]!=release_digest:
            raise ValueError("recovery attempt belongs to another release")
        current = _read(root/"progress.json")
        if current["state"]!="complete":
            raise RuntimeError(f"unfinished report recovery requires review: {receipt}")
    else:
        evidence = _terminal_failure(root,fold_id,epoch_cap)
        if evidence is None:
            code = launch(command)
            if code == 0:
                return 0
            evidence = _terminal_failure(root,fold_id,epoch_cap)
            if evidence is None:
                return code
        archive.mkdir(exist_ok=True,parents=True)
        for file in (root/evidence["group"]/"checkpoint_last.pt",root/"run_manifest.json",root/"progress.json"):
            shutil.copyfile(file,archive/file.name)
        if (sha256_file(archive/"checkpoint_last.pt")!=evidence["last_sha256"]
                or sha256_file(archive/"run_manifest.json")!=evidence["manifest_sha256"]):
            raise ValueError("training evidence changed while preparing report recovery")
        proof = dict(release_sha256=release_digest,state="replaying",original=evidence,
                     started_at=datetime.now(timezone.utc).isoformat())
        atomic_write_json(receipt,proof)
        code = launch(["--resume" if c=="--no-resume" else c for c in command])
        if code:
            atomic_write_json(receipt,{**proof,"state":"failed","exit_code":code})
            return code
    verify_final_report_recovery(root,release_digest)
    return 0
