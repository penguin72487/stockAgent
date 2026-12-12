"""A native task key/receipt can select research data; paths from clients cannot."""

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_provider_archive as archive


def doc(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


def table(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    p = data if isinstance(data, pa.Table) else pa.table(data)
    pq.write_table(p, path)
    return sha(path)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def finmind(
    repo, tier="complement", name="Daily", code="2330", part="history", more=False
):
    root = repo / "data_finmind" / tier
    root.mkdir(parents=True, exist_ok=True)
    doc(
        root / "status.json",
        {"series": {name: {"rows": 100, "complete": 1}, "NoRows": {"rows": 0}}},
    )
    hashed = hashlib.sha256(code.encode()).hexdigest()[:12] if code else "all"
    folder = root / "parquet" / name / hashed / part
    p = folder / "tmp.parquet"
    digest = table(p, {"value": [7, 8]})
    p.rename(folder / (digest + ".parquet"))
    p = folder / (digest + ".parquet")
    receipt = root / "receipts" / name / hashed / (part + ".json")
    doc(
        receipt,
        {
            "dataset": name,
            "data_id": code,
            "partition": part,
            "kind": "id_history",
            "status": "complete",
            "rows": 2,
            "parquet_path": p.relative_to(root).as_posix(),
            "sha256": digest,
            "parquet_size_bytes": p.stat().st_size,
        },
    )
    with sqlite3.connect(root / "queue.sqlite3") as c:
        c.execute(
            "create table if not exists tasks(dataset text,data_id text,partition text,state text,rows integer,receipt_path text,kind text, primary key(dataset,data_id,partition))"
        )
        c.execute(
            "create index if not exists idx_finmind_dataset_state on tasks(dataset,state)"
        )
        c.execute(
            "create table if not exists finmind_monitor_meta_v1(id integer primary key,epoch,seq,token)"
        )
        c.execute(
            "create table if not exists finmind_monitor_events_v1(seq integer primary key,task_key,previous,token)"
        )
        c.execute(
            "insert or ignore into finmind_monitor_meta_v1 values(1,'epoch',0,'start')"
        )
        c.execute(
            "insert into tasks values(?,?,?,'complete',2,?,'id_history')",
            (name, code, part, receipt.relative_to(root).as_posix()),
        )
        if more:
            c.executemany(
                "insert into tasks values(?,?,?,'complete',1,null,'id_history')",
                [(name, str(i), "history") for i in range(1000, 1070)],
            )
            c.execute(
                "insert into tasks values(?,'no_data','history','observed_empty',0,null,'id_history')",
                (name,),
            )
    return f"finmind:{tier}:{name}", receipt, p


def members(repo, ds, **kwargs):
    return archive.provider_selection(repo, dict(kind="members", dataset=ds, **kwargs))


def selected(repo, ds, page, index=None):
    return archive.provider_selection(
        repo,
        {
            "kind": "columns",
            "dataset": ds,
            "members_revision": page["members_revision"],
            "member": page["members"][0]["index"] if index is None else index,
        },
    )


def test_native_queue_prefix_paging_handles_and_independent_finmind_owners(tmp_path):
    ds, _, p = finmind(tmp_path, more=True)
    sponsor, _, _ = finmind(tmp_path, tier="sponsor")
    assert set(archive.provider_catalog(tmp_path)) == {ds, sponsor}
    first = members(tmp_path, ds)
    second = members(
        tmp_path,
        ds,
        offset=first["next_offset"],
        members_revision=first["members_revision"],
    )
    assert (
        len(first["members"]) == 64
        and len(second["members"]) == 7
        and first["total"] == first["member_count"] == 71
    )
    assert not (
        {m["index"] for m in first["members"]} & {m["index"] for m in second["members"]}
    )
    searched = members(tmp_path, ds, q="2330 history")
    assert searched["total"] == 1
    s = selected(tmp_path, ds, searched)
    assert (
        s["source_path"] == p
        and s["expected_sha"] == sha(p)
        and s["expected_rows"] == 2
    )
    unknown = selected(tmp_path, ds, searched, index=999)
    assert unknown == {"status": "source_changed"} and "source_path" not in unknown
    assert selected(tmp_path, sponsor, searched) == {"status": "source_changed"}


def test_pin_replays_unrelated_events_but_rejects_changed_pagination(tmp_path):
    ds, _, _ = finmind(tmp_path)
    baseline = members(tmp_path, ds)
    db = tmp_path / "data_finmind/complement/queue.sqlite3"
    with sqlite3.connect(db) as c:
        c.execute(
            "insert into finmind_monitor_events_v1 values(1,?,'start','v1')",
            (json.dumps(["Other", "A", "history"]),),
        )
        c.execute("update finmind_monitor_meta_v1 set seq=1,token='v1'")
    assert (
        members(tmp_path, ds, members_revision=baseline["members_revision"])["status"]
        == "observed"
    )
    with sqlite3.connect(db) as c:
        c.execute(
            "insert into finmind_monitor_events_v1 values(2,?,'v1','v2')",
            (json.dumps(["Daily", "A", "history"]),),
        )
        c.execute("update finmind_monitor_meta_v1 set seq=2,token='v2'")
    assert members(tmp_path, ds, members_revision=baseline["members_revision"]) == {
        "status": "source_changed"
    }
    # A previously issued unchanged logical key can still be selected by PK.
    assert selected(tmp_path, ds, baseline)["status"] == "observed"
    with sqlite3.connect(db) as c:
        c.execute("update tasks set state='unknown' where dataset='Daily'")
    assert selected(tmp_path, ds, baseline) == {"status": "source_changed"}


def test_retained_positive_receipt_survives_failed_refresh_without_calling_it_complete(
    tmp_path,
):
    ds, rc, p = finmind(tmp_path, code="", part="latest")
    root = tmp_path / "data_finmind/complement"
    doc(
        root / "status.json",
        {"series": {"Daily": {"rows": 0, "retained_rows": 2, "complete": 0}}},
    )
    with sqlite3.connect(root / "queue.sqlite3") as c:
        c.execute("update tasks set state='retry_exhausted'")
    page = members(tmp_path, ds)
    assert page["total"] == 1 and "retry_exhausted" in page["members"][0]["label"]
    assert selected(tmp_path, ds, page)["expected_sha"] == sha(p)
    old = json.loads(rc.read_bytes())
    old["status"] = "retry_exhausted"
    doc(rc, old)
    assert selected(tmp_path, ds, page) == {"status": "receipt_mismatch"}


@pytest.mark.parametrize(
    "failure,status",
    [
        ("wrong_id", "receipt_mismatch"),
        ("escape", "redirected_member"),
        ("missing", "cold_unavailable"),
        ("redirect", "redirected_member"),
        ("wrong_rows", "receipt_mismatch"),
        ("wrong_digest", "receipt_mismatch"),
        ("unsupported", "unsupported_storage"),
    ],
)
def test_finmind_fail_closed_without_exposing_local_paths(tmp_path, failure, status):
    ds, receipt, p = finmind(tmp_path, code="", part="2026-11-24")
    page = members(tmp_path, ds, q="2026-11")
    r = json.loads(receipt.read_bytes())
    if failure == "wrong_id":
        r["data_id"] = "9999"
    if failure == "wrong_rows":
        r["rows"] = 9
    if failure == "escape":
        r["parquet_path"] = "../../private"
    if failure == "missing":
        p.unlink()
    if failure == "redirect":
        true = p.rename(p.with_name("other.parquet"))
        p.symlink_to(true)
    if failure == "wrong_digest":
        r["sha256"] = "b" * 64
    if failure == "unsupported":
        r.pop("parquet_path")
    doc(receipt, r)
    assert selected(tmp_path, ds, page) == {"status": status}


def test_retained_sealed_manifest_receipt_uses_byte_sha_not_filename_digest(
    tmp_path, monkeypatch
):
    from stockagent.data.partitioned_parquet import (
        ParquetSource,
        write_partitioned_table,
    )
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "locks"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *a, **k: {})
    ds, receipt, p = finmind(tmp_path)
    # An actual frozen provider generation can have a logical manifest digest
    # different from the checksum of the manifest JSON bytes.
    data = pq.read_table(p)
    saved = write_partitioned_table(
        data,
        p.parent / "history.parquet.manifest.json",
        period="rows",
        date_column=None,
        partition_rows=2,
        source_identity={
            "contract": "finmind_history_working_rows_v3",
            "dataset": "Daily",
            "data_id": "2330",
            "kind": "id_history",
        },
    )
    dest = Path(saved["immutable_manifest"])
    r = json.loads(receipt.read_bytes())
    r.update(
        parquet_path=dest.relative_to(tmp_path / "data_finmind/complement").as_posix(),
        sha256=sha(dest),
        parquet_size_bytes=dest.stat().st_size,
    )
    doc(receipt, r)
    s = selected(tmp_path, ds, members(tmp_path, ds))
    assert s["source_path"] == dest and s["expected_sha"] == sha(dest)
    assert sha(dest) != dest.stem.removeprefix("generation_")
    with ParquetSource(s["source_path"]) as src:
        assert src.rows == s["expected_rows"] and src.byte_sha256 == s["expected_sha"]


def test_retained_us_minute_overlay_has_priority_and_other_datasets_cannot_select_it(
    tmp_path,
):
    ds, rc, p = finmind(
        tmp_path, name="USStockPriceMinute", code="AAA", part="2024-09-06"
    )
    root = tmp_path / "data_finmind/complement"
    q = members(tmp_path, ds)
    assert selected(tmp_path, ds, q)["source_path"] == p
    r = json.loads(rc.read_bytes())
    moved = root / "working_incremental_v1" / p.relative_to(root)
    moved.parent.mkdir(parents=True)
    p.rename(moved)
    r["parquet_path"] = moved.relative_to(root).as_posix()
    override = root / "working_incremental_v1" / rc.relative_to(root)
    doc(override, r)
    assert (
        selected(tmp_path, ds, q)["status"] == "receipt_mismatch"
    )  # new head exists; old queue pointer is not authority
    with sqlite3.connect(root / "queue.sqlite3") as c:
        c.execute(
            "update tasks set receipt_path=?", (override.relative_to(root).as_posix(),)
        )
    assert selected(tmp_path, ds, q)["source_path"] == moved


def test_us_minute_owner_reader_reuses_fixed_history_across_requests(tmp_path, monkeypatch):
    from stockagent.data_sync import finmind_history_reader as history
    from stockagent.live.tw_research_archive import build_archive

    ds, receipt, payload = finmind(tmp_path, name='USStockPriceMinute', code='AAA', part='2024-09-06')
    page = members(tmp_path, ds)
    saved = {path: path.read_bytes() for path in (receipt, payload)}
    for path in saved:
        path.unlink()
    borrowed = []

    @contextmanager
    def borrow(owner, logical):
        assert owner == tmp_path/'data_finmind/complement' and logical in saved
        with TemporaryDirectory(dir=tmp_path) as working:
            member = Path(working)/logical.name
            member.write_bytes(saved[logical])
            borrowed.append(member)
            yield member, 'b'*64

    monkeypatch.setattr(history, 'open_retained_member', borrow)
    query = {'kind': 'columns', 'dataset': ds, 'member': page['members'][0]['index'],
             'members_revision': page['members_revision']}
    first = build_archive(tmp_path, query, owner=True)
    assert first['status'] == 'observed' and first['source_rows'] == 2
    assert first['columns'][0]['key'] == 'value'
    second = build_archive(tmp_path, {**query, 'version': first['version']}, owner=True)
    assert second['status'] == 'observed' and second['version'] == first['version']
    assert len(borrowed) == 4 and all(not path.exists() for path in borrowed)
    saved[payload] = saved[payload].replace(b'PAR1', b'PAR2', 1)
    assert build_archive(tmp_path, query, owner=True)['status'] != 'observed'


def tej_desktop(repo):
    root = repo / "data_tej"
    t = "1" * 24
    k = "2" * 24
    p = root / f"datasets/v4/native_key/{t}/{k}.parquet"
    digest = table(p, {"mdate": ["2026-11-25"], "value": ["4.10"]})
    rc = root / "receipts" / (k + ".json")
    doc(
        rc,
        {
            "provider": "tej_smart_wizard",
            "table_id": t,
            "task_id": k,
            "exported_rows": 1,
            "parquet_path": p.relative_to(root).as_posix(),
            "parquet_bytes": p.stat().st_size,
            "parquet_sha256": digest,
        },
    )
    with sqlite3.connect(root / "queue.sqlite3") as c:
        c.execute("create table tables(table_id primary key,name text)")
        c.execute("insert into tables values(?,'利率研究')", (t,))
        c.execute(
            "create table tasks(task_id primary key,receipt_path,actual_rows,scope_contract,table_id,kind,state)"
        )
        c.execute(
            "insert into tasks values(?,?,1,'legacy_scope_unverified_v3',?,'download','complete')",
            (k, rc.relative_to(root).as_posix(), t),
        )
    return "tej:desktop:" + t, rc, p


def tej_api(repo, legacy=False):
    root = repo / "data_tej/api_trial_v1"
    req = "3" * 32
    native = "TRAIL/AIND"
    f = root / "pages/AIND" / req
    raw = f.with_suffix(".json")
    columns = [{"name": "x", "type": "integer"}]
    doc(raw, {"datatable": {"columns": columns, "data": [[3]]}})
    p = f.with_suffix(".parquet")
    tab = pa.table({"x": [3]}).replace_schema_metadata(
        {
            b"source_table_id": native.encode(),
            b"source_contract": b"tej_trial_native_pages_v1",
            b"source_columns": json.dumps(columns).encode(),
        }
    )
    digest = table(p, tab)
    rc = f.with_suffix(".receipt.json")
    r = {
        "table_id": native,
        "contract": "tej_trial_native_pages_v1",
        "request_id": req,
        "columns": columns,
        "rows": 1,
        "raw_sha256": sha(raw),
        "raw_path": raw.relative_to(root).as_posix(),
        "parquet_path": p.relative_to(root).as_posix(),
    }
    if not legacy:
        r["parquet_sha256"] = digest
    doc(rc, r)
    with sqlite3.connect(root / "queue.sqlite3") as c:
        c.execute(
            "create table pages(table_id,request_id,raw_path,parquet_path,receipt_path,rows,sha256)"
        )
        c.execute(
            "insert into pages values(?,?,?,?,?,?,?)",
            (
                native,
                req,
                r["raw_path"],
                r["parquet_path"],
                rc.relative_to(root).as_posix(),
                1,
                sha(raw),
            ),
        )
    return "tej:api:TRAIL.AIND", rc, p


def test_tej_distinct_desktop_and_api_authorities(tmp_path):
    desktop, rc, p = tej_desktop(tmp_path)
    api, _, api_path = tej_api(tmp_path)
    assert set(archive.provider_catalog(tmp_path)) == {desktop, api}
    dpage = members(tmp_path, desktop)
    assert "舊版範圍未驗證" in dpage["members"][0]["label"]
    assert selected(tmp_path, desktop, dpage)["expected_sha"] == sha(p)
    assert selected(tmp_path, api, members(tmp_path, api))["expected_sha"] == sha(
        api_path
    )
    r = json.loads(rc.read_bytes())
    r["task_id"] = "4" * 24
    doc(rc, r)
    assert selected(tmp_path, desktop, dpage) == {"status": "receipt_mismatch"}


def test_tej_legacy_raw_sha_requires_exact_value_parity_not_self_endorsement(tmp_path):
    api, _, p = tej_api(tmp_path, legacy=True)
    page = members(tmp_path, api)
    assert selected(tmp_path, api, page)["expected_sha"] == sha(p)
    orig = pq.read_table(p)
    table(p, pa.Table.from_arrays([pa.array([4])], schema=orig.schema))
    assert selected(tmp_path, api, page) == {"status": "receipt_mismatch"}


def news(repo):
    root = repo / "data_news"
    g = "versions/20261101T010101Z-abcdef12"
    parent = "versions/20260901T010101Z-abcdef12"
    parts = []
    for name in archive._NEWS:
        p = root / parent / name / "part-000000.parquet"
        digest = table(p, {"value": [1]})
        parts.append(
            {
                "path": p.relative_to(root).as_posix(),
                "table_name": name,
                "rows": 1,
                "sha256": digest,
                "bytes": p.stat().st_size,
            }
        )
    counts = {k: 1 for k in archive._NEWS}
    m = {
        "contract_version": 2,
        "generation": g,
        "state": "ready",
        "row_counts": counts,
        "parts": parts,
    }
    doc(root / "manifest.json", m)
    doc(
        root / "verification.json",
        {
            "state": "verified",
            "generation": g,
            "row_counts": counts,
            "parts_verified": len(parts),
            "bytes_verified": sum(p["bytes"] for p in parts),
            "manifest_content_sha256": hashlib.sha256(
                json.dumps(m, sort_keys=True).encode()
            ).hexdigest(),
        },
    )
    return root, m


def test_news_supports_all_tables_and_retained_older_generation_parts(tmp_path):
    r, m = news(tmp_path)
    assert set(archive.provider_catalog(tmp_path)) == {
        "news:manifest:" + n for n in archive._NEWS
    }
    for n in archive._NEWS:
        ds = "news:manifest:" + n
        sel = selected(tmp_path, ds, members(tmp_path, ds))
        assert sel["source_path"].is_relative_to(r) and sel["expected_sha"] == sha(
            sel["source_path"]
        )
    m["parts"][0]["path"] = "versions/../../private"
    doc(r / "manifest.json", m)
    assert not archive.provider_catalog(tmp_path)
    assert members(tmp_path, "news:manifest:articles") == {"status": "receipt_mismatch"}
