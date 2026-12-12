import hashlib
import json
from datetime import datetime

import pytest

from scripts import audit_tw_score_attribution_opening as audit


DAY = "2026-11-25"
NOW = datetime.fromisoformat(DAY+"T09:20:00+08:00")


def _row(sid="demo-first", seconds="10", **values):
    return {"market":"demo", "session_date":DAY, "status":"ready", "signal_id":sid,
            "gate_at":DAY+"T09:00:00+08:00", "artifact_published_at":DAY+f"T09:00:{seconds}+08:00", **values}


def _seed(path):
    path.write_bytes(b"known preopen prefix\n")
    with path.open("rb") as file:
        return {"id":audit.stat_id(path.stat()),"offset":path.stat().st_size,
                "boundary_sha256":audit.fence_hash(file,path.stat().st_size)}


def _append(path, *rows):
    with path.open("a") as file:
        for row in rows:
            file.write(json.dumps(row)+"\n")


def test_only_valid_native_ready_and_revision_rows_supply_denominator(tmp_path):
    path = tmp_path/"native.jsonl"
    prefix = _seed(path)
    revision = _row("demo-rev","20",event="opening_signal_revision",worker_started_at=DAY+"T09:00:18+08:00")
    _append(path,_row(),_row(),revision,_row("bad",status="failed"),_row("time",seconds="-5"),
            _row("demo-future",artifact_published_at=DAY+"T09:21:00+08:00"))
    pubs, counts = audit.publications(path,prefix,DAY,{"demo":None},NOW)
    assert set(pubs) == {("demo","demo-first"),("demo","demo-rev")}
    assert pubs[("demo","demo-first")]["from_open_ms"] == 10000
    assert pubs[("demo","demo-rev")]["work_to_publication_ms"] == 2000
    assert counts == {"malformed_native_rows":1,"conflicting_identities":0,"future_rows":1}


def test_conflicting_identity_and_replaced_journal_fail_closed(tmp_path):
    path = tmp_path/"native.jsonl"
    prefix = _seed(path)
    _append(path,_row(),_row(seconds="12"))
    pubs, counts = audit.publications(path,prefix,DAY,{"demo":None},NOW)
    assert not pubs and counts["conflicting_identities"] == 1
    path.rename(tmp_path/"prior.jsonl")
    _seed(path)
    with pytest.raises(ValueError,match="changed generation"):
        audit.publications(path,prefix,DAY,{"demo":None},NOW)


def test_legacy_initial_id_joins_only_its_own_day_and_market(tmp_path):
    sid = "demo-2026-11-25 09:00:01-090002-74eec5"
    assert audit.valid_signal_id(sid,"demo",DAY,revision=False)
    assert audit.summary_file(tmp_path,sid,DAY) is None
    path = tmp_path/"2026-11-25 09:00:01"/sid/"summary.json"
    path.parent.mkdir(parents=True)
    path.write_text("{}")
    assert audit.summary_file(tmp_path,sid,DAY) == path
    assert not audit.valid_signal_id(sid,"demo",DAY,revision=True)
    assert not audit.valid_signal_id(sid,"other",DAY,revision=False)
    assert not audit.valid_signal_id(sid,"demo","2026-11-26",revision=False)
    assert not audit.valid_signal_id("demo-../"+sid,"demo",DAY,revision=False)


def test_non_execution_reference_is_separate_from_execution_denominator():
    assert audit.publication_lane({"live_latency":{"input_to_reference_pointer_ms":14}}) == "reference"
    assert audit.publication_lane({"live_latency":{"input_to_execution_pointer_ms":15}}) == "execution"
    assert audit.publication_lane({}) == "unconfirmed"


def test_capture_and_score_verification_need_separate_matching_receipts(tmp_path):
    import numpy as np
    from stockagent.live.score_verification import commit_score_proof

    key = "a"*32
    vault = tmp_path
    tmp_path = audit.revision_directory(vault, "demo", DAY, key)
    tmp_path.mkdir(parents=True)
    job = {"contract":audit.CAPTURE_CONTRACT,"market":"demo","day":DAY,"phase":"opening","key":key,
           "signal_id":"sig","status":"captured","score_field":"score_logits","mask":[True],
           "execution_weights_sha256":"1"*64,"code_sha256":"2"*64}
    sig = hashlib.sha256(json.dumps(job,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
    job["receipt_id"] = sig
    assert audit.capture_status(tmp_path,"demo",DAY,key,"sig")[0] == "missing_original"
    (tmp_path/"capture.json").write_text(json.dumps(job))
    (tmp_path/"input.json").write_text(json.dumps(job))
    assert audit.capture_status(tmp_path,"demo",DAY,key,"sig")[:2] == ("captured","awaiting_background")
    report = {"market":"demo","day":DAY,"key":key,"input_receipt":"wrong",
              "status":"waiting_baseline","original_score_verified":True,"maximum_score_error":0}
    (tmp_path/"progress.json").write_text(json.dumps(report))
    assert audit.capture_status(tmp_path,"demo",DAY,key,"sig")[1] == "worker_waiting_baseline"
    report["input_receipt"] = sig
    (tmp_path/"progress.json").write_text(json.dumps(report))
    assert audit.capture_status(tmp_path,"demo",DAY,key,"sig")[1] == "worker_waiting_baseline"
    commit_score_proof(vault, job, eligible=np.array([True]), expected=np.array([1.]),
        got=np.array([1.]), maximum_error=0., exact=True)
    assert audit.capture_status(tmp_path,"demo",DAY,key,"sig")[1] == "exact_waiting_historical_baseline"
    assert audit.capture_status(tmp_path,"demo",DAY,key,"other-signal")[0] == "receipt_mismatch"
