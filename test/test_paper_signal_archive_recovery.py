"""Original model targets can be recovered without inventing order/fill facts."""
from datetime import datetime
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

from stockagent.live import paper_signal_commit_recovery as recovery
from stockagent.live import paper_journal

DAY="2026-11-11"
CLOCK=datetime.fromisoformat("2026-11-12T00:40:01+08:00")

def encode(row):return (json.dumps(row,ensure_ascii=False,separators=(",",":"))+"\n").encode()

def case(tmp_path, *, unicode_prefix=False):
    root=tmp_path/"book";root.mkdir()
    (root/"state.json").write_bytes(encode({"simulation_only":True,"production_order_possible":False,
        "modes":{"m":{"positions":{}}}}))
    for name in ("fills.jsonl","orders.jsonl"):(root/name).write_bytes(encode({"signal_id":"prior"}))
    targets=[{"symbol":s,"name":"原始模型", "action":"SELL" if w else "HOLD",
        "score":.3,"raw_score":.3,"target_weight":w,"open_price":50.} for s,w in (("A",0.),("B",-.2),("C",0.))]
    source=tmp_path/"source";source.mkdir()
    sid="original-source";ready=DAY+"T09:04:00+08:00"
    summary={"market":"m","signal_id":sid,"asof_date":DAY+"T09:03:00+08:00","signal_ready_at":ready}
    (source/"summary.json").write_bytes(encode(summary))
    (source/"execution_weights.json").write_bytes(encode({"schema_version":1,"market":"m","signal_id":sid,"rows":targets}))
    row={**targets[0],"market":"m","signal_id":sid,"session_date":DAY,
        "source_signal_at":summary["asof_date"],"signal_at":ready,"recorded_at":ready}
    previous=encode({"session_date":"2026-11-10","signal_id":"previous","symbol":"P"})
    retained=encode(row);prefix='{"market":"m",'+('"name":"台股",' if unicode_prefix else '')+'"x":0,'
    foreign=encode({"market":"other","signal_id":"valid-suffix","session_date":DAY,"symbol":"X"})
    original=prefix.encode()+foreign;raw=previous+retained+original
    (root/"signals.jsonl").write_bytes(raw)
    proof={"contract":recovery.NO_EXECUTION_CONTRACT,"market":"m","session_date":DAY,
        "signal_id":sid,"previous_signal_id":"prior","registered_signal_id":"prior",
        "simulation_only":True,"broker_orders":False,"positions":[],"executed_interrupted_rows":0,
        "inventory_fees_realized_verified":True,"signal_archive_integrity_asserted":False,
        "execution_journals":{name:{"size":1,"sha256":"0"*64} for name in ("fills.jsonl","orders.jsonl","events.jsonl")}}
    receipt=root/"signal_commit_recovery_receipts/proof.json";receipt.parent.mkdir();receipt.write_bytes(encode(proof))
    event={**proof,"event":recovery.NO_EXECUTION_EVENT,"receipt_path":str(receipt.relative_to(root)),
        "receipt_sha256":hashlib.sha256(receipt.read_bytes()).hexdigest()}
    (root/"events.jsonl").write_bytes(encode(event))
    inventory={"contract":"source_verified_original_signal_archive_recovery_inventory_v1",
        "source":str(root/"signals.jsonl"),"source_generation":list(recovery._identity((root/"signals.jsonl").stat())),
        "session_date":DAY,"signal_id":sid,"spans":[[len(previous),len(raw)]],
        "malformed_rows":[{"offset":len(previous+retained),"length":len(original),"sha256":hashlib.sha256(original).hexdigest()}],
        "source_pins":{p.name:recovery._archive_source_pin(p) for p in source.iterdir()},
        "retained_rows":{"A":row},"retained_target_count":1,"original_source_target_count":3,
        "missing_target_count":2,"session_source_sha256":hashlib.sha256(retained+original).hexdigest()}
    return root,inventory,raw

@pytest.mark.parametrize("unicode_prefix",[False,True])
def test_source_recovery_keeps_every_original_clock_and_unknown_execution(tmp_path,unicode_prefix):
    root,inventory,before=case(tmp_path,unicode_prefix=unicode_prefix)
    plan=recovery.plan_source_archive_recovery(root,inventory,recorded_at=CLOCK)
    original={p.name:p.read_bytes() for p in root.iterdir() if p.is_file() and p.name!="signals.jsonl"}
    result=recovery.apply_source_archive_recovery(root,plan)
    assert result["verification"]["source_targets_complete"] is True
    assert result["verification"]["source_target_count"]==3
    assert result["verification"]["original_execution_fields_complete"] is False
    rows=[json.loads(line) for line in (root/"signals.jsonl").read_bytes().splitlines()]
    assert rows[0]["symbol"]=="P" and rows[2]["signal_id"]=="valid-suffix"
    new=rows[-2:]
    assert {r["symbol"] for r in new}=={"B","C"}
    assert all(r["filled_shares"]==0 and r["requested_shares"] is None and r["execution_price"] is None for r in new)
    assert all(r["recorded_at"]==CLOCK.isoformat() and r["signal_at"]==DAY+"T09:04:00+08:00" for r in new)
    assert all((root/name).read_bytes()==raw for name,raw in original.items())
    saved=Path(result["directory"])/"original-fragment.jsonl.bin"
    assert saved.read_bytes()==before[inventory["malformed_rows"][0]["offset"]:]
    recovery.require_completed_source_archive_recovery(root)
    with pytest.raises(ValueError,match="already exists"):
        recovery.apply_source_archive_recovery(root,plan)

@pytest.mark.parametrize("mutation",["source","archive","execution","inventory","clock"])
def test_source_recovery_refuses_unproven_inputs(tmp_path,mutation):
    root,inventory,_=case(tmp_path)
    if mutation=="source":Path(inventory["source_pins"]["summary.json"]["path"]).write_text("{}")
    elif mutation=="archive":(root/"signals.jsonl").write_bytes((root/"signals.jsonl").read_bytes()+b" ")
    elif mutation=="execution":(root/"fills.jsonl").write_bytes(encode({"order_id":"contains-original-source"}))
    elif mutation=="inventory":(root/"state.json").write_bytes(encode({"simulation_only":True,"production_order_possible":False,
        "modes":{"m":{"positions":{"p":{"signed_shares":1000}}}}}))
    clock=CLOCK.replace(tzinfo=None) if mutation=="clock" else CLOCK
    with pytest.raises((ValueError,OSError)):
        recovery.plan_source_archive_recovery(root,inventory,recorded_at=clock)

def test_failed_readback_restores_exact_original_archive(tmp_path,monkeypatch):
    root,inventory,before=case(tmp_path)
    plan=recovery.plan_source_archive_recovery(root,inventory,recorded_at=CLOCK)
    def fail(*a,**k):raise ValueError("independent rejection")
    monkeypatch.setattr(recovery,"verify_source_archive_recovery",fail)
    with pytest.raises(ValueError,match="independent rejection"):
        recovery.apply_source_archive_recovery(root,plan)
    assert (root/"signals.jsonl").read_bytes()==before
    assert json.loads((root/"signal_archive_recovery/active.json").read_bytes())["status"]=="rolled_back"

def test_process_crash_blocks_startup_then_explicit_resume_verifies_source(tmp_path):
    root,inventory,_=case(tmp_path)
    plan=recovery.plan_source_archive_recovery(root,inventory,recorded_at=CLOCK)
    saved=tmp_path/"plan.json";saved.write_text(json.dumps(plan))
    code="""
import json,os,sys
from pathlib import Path
from stockagent.live import paper_journal as journal
from stockagent.live.paper_signal_commit_recovery import apply_source_archive_recovery
journal._append_bytes=lambda *a,**k:os._exit(81)
apply_source_archive_recovery(Path(sys.argv[1]),json.loads(Path(sys.argv[2]).read_bytes()))
"""
    result=subprocess.run([sys.executable,"-B","-c",code,str(root),str(saved)],check=False)
    assert result.returncode==81
    with pytest.raises(OSError,match="interrupted"):
        paper_journal.recover_pending_journal_heads(root)
    resumed=recovery.resume_source_archive_recovery(root)
    assert resumed["verification"]["source_targets_complete"] is True
    paper_journal.recover_pending_journal_heads(root)


@pytest.mark.parametrize("chunk",[1,7,31,127,4096])
def test_whole_archive_audit_reconstitutes_original_bytes_across_every_chunk_boundary(tmp_path,chunk):
    from scripts.audit_tw_day_trade_signal_archive import audit_archive
    root,inventory,before=case(tmp_path,unicode_prefix=True)
    plan=recovery.plan_source_archive_recovery(root,inventory,recorded_at=CLOCK)
    recovery.apply_source_archive_recovery(root,plan)
    result=audit_archive(root/'signals.jsonl',repair_plan=plan,expected_original_sha256=hashlib.sha256(before).hexdigest(),
        output=tmp_path/'audit.json',chunk_bytes=chunk)
    assert result['status']=='passed' and result['malformed_records']==0
    assert result['original_bytes_outside_approved_prefix_unchanged'] is True
    assert result['audited_records']==5 and result['original_execution_fields_complete'] is False
