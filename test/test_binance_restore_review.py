"""An independent negative check on the reader candidate."""
import pytest
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data_sync import binance_closed_month as original
from stockagent.data_sync import binance_restored_months as gate
import test_binance_restore_gate as tests
import test_binance_restore_scope as f

month=f.month

@pytest.mark.parametrize("action",["occupied","changed","replayed"])
def test_private_root_both_sides(tmp_path,monkeypatch,month,action):
    case=f.build(tmp_path,monkeypatch,month)
    pin=tests.approval(case)
    root=case["target"]
    calls=[]
    if action!="changed":
        tests.exercise(case,pin)
    if action=="occupied":
        root.chmod(0o755)
    def guard():
        calls.append(1)
        if action!="occupied" and len(calls)==3:
            root.chmod(0o755)
    with pytest.raises(ValueError,match="private root"):
        tests.exercise(case,pin,build=action=="changed",guard=guard)
    assert root.stat().st_mode&0o7777==0o755

@pytest.mark.parametrize("stream",[False,True])
def test_require_day_summary(tmp_path,monkeypatch,month,stream):
    case=f.build(tmp_path,monkeypatch,month)
    approval=tests.approval(case)
    path=approval.path(case["source"])
    first,count=original._period(**f.SCOPE)
    with ParquetSource(path,verify_cache=False) as selected:
        # Model a stale typed digest but correct Parquet bytes. No physical
        # read changed. A caller may not substitute lengths for typed values.
        claims=selected.manifest["members"]
        assert len(claims)==29 and claims[-1]["values_sha256"]!="0"*64
        claims[-1]["values_sha256"]="0"*64
        with pytest.raises(ValueError,match="day values"):
            if stream:gate._stream(selected,approval,first,count)
            else:gate._full(selected,approval)
