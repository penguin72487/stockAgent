"""Public profile optimization must be row-, dtype- and source-fence equivalent."""
from datetime import date, datetime, timezone

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data import working_parquet
from stockagent.live.public_daily_quotes import read_verified_date_projection
from stockagent.live import tw_research_profile as profile


def project(source, native, *, ids=None, start="2026-11-24", end="2026-11-25"):
    return read_verified_date_projection(source, start=start, end=end, columns=["value","date","symbol"],
        symbol_column="symbol",symbols={"2330"} if ids is None else ids,prefiltered_symbol=native)


@pytest.mark.parametrize("clock",[pa.date32(),pa.date64(),pa.string(),pa.large_string()])
@pytest.mark.parametrize("statistics",[True,False])
def test_exact_rows_order_schema_zero_conflicting_duplicates_and_nulls(tmp_path, clock, statistics):
    dates=["2026-11-20","2026-11-24","2026-11-24","2026-11-25","2026-11-25",None,"2026-11-26"]
    if pa.types.is_date(clock):
        dates=[date.fromisoformat(d) if d else None for d in dates]
    table=pa.table({"date":pa.array(dates,type=clock),"symbol":pa.array(["2330","2330","2330","2330",
        "0050","2330","2330"],type=pa.large_string()),"value":pa.array([42,0,-3,None,13,55,88],type=pa.int64()),
        "private_note":["not requested"]*7}).replace_schema_metadata({b"source":b"fixture"})
    path=tmp_path/"fact.parquet"
    pq.write_table(table,path,row_group_size=2,write_statistics=statistics)
    with ParquetSource(path) as source:
        for ids in ({"2330"},{"2330","0050"},{"no-match"}):
            old,new=(project(source,native,ids=ids) for native in (False,True))
            assert new.equals(old,check_metadata=True) and "private_note" not in new.column_names
        # This profile optimization applies only to one requested symbol.
        # Empty-set binding is left to the installed Arrow version.
        outcomes=[]
        for fast in (False,True):
            try:
                outcomes.append(project(source,fast,ids=set()).to_pylist())
            except pa.ArrowTypeError as exc:
                outcomes.append(type(exc))
        assert outcomes[0] == outcomes[1]
        assert project(source,True)["value"].to_pylist() == [0,-3,None]


def test_canonical_empty_successor_supersedes_still_present_old_parquet(tmp_path,monkeypatch):
    monkeypatch.setattr(working_parquet,"admit_source_growth",lambda *a,**kw: {"state":"admitted"})
    path=tmp_path/"security.parquet"
    original=pa.table({"date":["2026-11-25"],"symbol":["2330"],"value":[9]})
    pq.write_table(original,path)
    working_parquet.store_table(path,original,source_identity={"origin":"unit"})
    working_parquet.store_table(path,original.slice(0,0),source_identity={"origin":"unit"})
    assert pq.read_table(path).num_rows == 1
    with ParquetSource(path) as source:
        assert not source.members
        original_path,native=(project(source,force) for force in (False,True))
        assert native.num_rows == 0 and native.equals(original_path,check_metadata=True)


def test_native_scanner_failure_local_and_other_default_readers_still_work(tmp_path,monkeypatch):
    spec=profile._IDENTITY["listed_company"]
    row={"date":"2026-11-25",spec.code:"2330",spec.issue:"1151125","公司簡稱":"甲","_dataset":spec.dataset,
         "_source":spec.owner,"_url":spec.endpoint,"_downloaded_at_utc":"2026-11-25T06:00:00Z",
         "_payload_sha256":"f"*64,"_as_of_date":"2026-11-25"}
    path=tmp_path/(spec.dataset+".parquet")
    pq.write_table(pa.Table.from_pylist([row]),path)
    def fail(*a,**kw):
        raise pl.exceptions.ComputeError("bad native page")
    monkeypatch.setattr(pl,"scan_parquet",fail)
    result=profile.build_security_profile(tmp_path,symbol="2330",day="2026-11-25",now=datetime(2026,11,25,8,tzinfo=timezone.utc))
    assert result["sources"][0]["status"] == "source_unverified" and not result["fields"]
    with ParquetSource(path) as source:
        normal=read_verified_date_projection(source,start="2026-11-25",end="2026-11-25",columns=[spec.code])
        assert normal.to_pylist() == [{spec.code:"2330"}]


def test_nonstandard_clock_rejected_by_both_engines(tmp_path):
    path=tmp_path/"bad.parquet"
    pq.write_table(pa.table({"date":[123],"value":[0],"symbol":["2330"]}),path)
    with ParquetSource(path) as src:
        for fast in (False,True):
            with pytest.raises(ValueError,match="observation clock"):
                project(src,fast)


def test_optional_accelerator_uninstalled_preserves_arrow_read(tmp_path,monkeypatch):
    import builtins
    original=builtins.__import__
    path=tmp_path/"security.parquet"
    pq.write_table(pa.table({"date":["2026-11-25"],"symbol":["2330"],"value":[-4.0]}),path)
    def no_polars(name,*a,**kw):
        if name == "polars":
            raise ImportError("not installed")
        return original(name,*a,**kw)
    with ParquetSource(path) as src:
        old=project(src,False)
        monkeypatch.setattr(builtins,"__import__",no_polars)
        assert project(src,True).equals(old,check_metadata=True)


def test_untouched_corrupt_member_and_pointer_change_never_become_empty_results(tmp_path,monkeypatch):
    monkeypatch.setattr(working_parquet,"admit_source_growth",lambda *a,**kw: {"state":"admitted"})
    path=tmp_path/"security.parquet"
    table=pa.table({"date":["2026-11-20","2026-11-25"],"symbol":["OTHER","2330"],"value":[7,6]})
    write=lambda t:working_parquet.store_table(path,t,source_identity={"origin":"unit"},partition_rows=1)
    write(table)
    with pytest.raises(ValueError,match="changed"):
        with ParquetSource(path) as src:
            assert project(src,True)["value"].to_pylist() == [6]
            write(table.append_column("next",pa.array([0,1])))
    with ParquetSource(path) as src:
        unrelated=src.members[0]
    # Isolated test fixture only: damage a member outside both predicates.
    unrelated.chmod(0o644)
    with unrelated.open("ab") as stream:
        stream.write(b"x")
    unrelated.chmod(0o444)
    with pytest.raises(ValueError,match="proof"):
        with ParquetSource(path) as src:
            project(src,True)
