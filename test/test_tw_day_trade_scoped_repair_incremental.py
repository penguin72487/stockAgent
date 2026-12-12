from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from paper_journal_fixtures import seed
from scripts import verify_tw_day_trade_scoped_repair_incremental as incremental
from stockagent.live import paper_journal


def test_managed_prefix_uses_original_head_and_compares_raw_append(tmp_path):
    raw = b'{"old":1}\n'
    appended = b'{"new":2}\n'
    path, pointer = seed(tmp_path, raw, name="fills.jsonl")
    before = path.stat()
    proof = {"prefix_bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
             "device": before.st_dev, "inode": before.st_ino}
    paper_journal.append_paper_journal(path, appended)
    digest, details = incremental.verified_managed_prefix(path, proof, pointer["head"]["sha256"])
    assert digest == proof["sha256"]
    assert details["append_bytes"] == len(appended)
    assert details["original_raw_prefix_sha256_verified"]
    assert list(incremental.bounded_suffix_rows(path, len(raw))) == [{"new": 2}]
    with pytest.raises(RuntimeError, match="extend"):
        incremental.verified_managed_prefix(path, proof, "0" * 64)
    with path.open("r+b") as stream:
        stream.write(b"X")
    with pytest.raises((RuntimeError, OSError), match="identity changed|differs"):
        incremental.verified_managed_prefix(path, proof, pointer["head"]["sha256"])


def test_head_recovery_requires_matching_pinned_baseline(tmp_path):
    root = tmp_path / "ledger"
    root.mkdir()
    receipt = {"contract": "native_engine_expected_append_head_recovery_v1",
        "recorded_at": "2026-11-17T08:00:00+08:00", "recovered": [
            {"contract": "paper_journal_verified_device_rebind_v1", "journal": name,
             "verified_bytes": 10, "head_sha256": "a" * 64}
            for name in ("fills.jsonl", "orders.jsonl")]}
    (root / "journal_recovery.json").write_text(json.dumps(receipt))
    baseline = {"recorded_at": "2026-11-17T09:00:00+08:00",
        "journals": {name: {"prefix_bytes": 10} for name in ("fills.jsonl", "orders.jsonl")}}
    rows, source = incremental._head_recovery(root, baseline)
    assert set(rows) == {"fills.jsonl", "orders.jsonl"}
    assert source["sha256"] == hashlib.sha256((root / "journal_recovery.json").read_bytes()).hexdigest()
    receipt["recovered"][0]["verified_bytes"] = 9
    (root / "journal_recovery.json").write_text(json.dumps(receipt))
    with pytest.raises(RuntimeError, match="original immutable head"):
        incremental._head_recovery(root, baseline)


def test_head_recovery_accepts_exact_pinned_parent_projection(tmp_path):
    live = tmp_path / "ledger"
    live.mkdir()
    prior_root = tmp_path / "prior"
    prior_root.mkdir()
    archived = prior_root / "accepted_code_snapshots_20261117"
    archived.mkdir()
    verifier = archived / "verify_tw_day_trade_scoped_repair_incremental.py"
    verifier.write_bytes(b"accepted verifier version\n")
    (prior_root / "ledger_repair_manifest.json").write_text(json.dumps({
        "status": "applied", "live_dir": str(live),
    }))
    proof = {name: {
        "original_raw_prefix_sha256_verified": True,
        "new_raw_equals_immutable": True,
        "original_prefix_bytes": 10,
        "append_bytes": 5,
        "current_head_sha256": "a" * 64,
    } for name in ("fills.jsonl", "orders.jsonl")}
    receipt_path = prior_root / "live_projection_acceptance.json"
    receipt = {
        "status": "live_projection_verified_history_api_pending",
        "recorded_at": "2026-11-17T08:30:00+08:00",
        "verifier_sha256": hashlib.sha256(verifier.read_bytes()).hexdigest(),
        "incremental_journal_proof": proof,
    }
    receipt_path.write_text(json.dumps(receipt))
    baseline = {
        "recorded_at": "2026-11-17T09:00:00+08:00",
        "journals": {name: {"prefix_bytes": 15} for name in proof},
    }
    heads, source = incremental._head_recovery(live, baseline, receipt_path)
    assert heads["fills.jsonl"] == {"verified_bytes": 15, "head_sha256": "a" * 64}
    assert source["contract"] == "verified_live_projection_parent_v1"
    baseline["journals"]["orders.jsonl"]["prefix_bytes"] = 16
    with pytest.raises(RuntimeError, match="does not match baseline"):
        incremental._head_recovery(live, baseline, receipt_path)
