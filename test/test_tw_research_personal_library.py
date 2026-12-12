from datetime import date, datetime
from email.message import Message
import json
import os
from pathlib import Path
from urllib.parse import urlencode

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live.dashboard_access import (
    PERSONAL_RESEARCH_ROUTES,
    permitted_path,
    personal_research_reader,
)
from stockagent.live.tw_research_archive import build_archive
from stockagent.live.tw_research_library import (
    build_research_library,
    research_library_query,
)

NOW = datetime.fromisoformat("2026-11-26T00:00:00+08:00")


def test_research_admits_only_the_private_edge_lan_owner_or_registered_owner_lane():
    proxy = Message()
    proxy["X-Forwarded-For"] = "192.168.50.15"
    proxy["X-WireGuard-Identity"] = "trusted-lan"
    proxy["X-WireGuard-Role"] = "owner"
    proxy["X-WireGuard-Device"] = "LAN"

    def ok(audience, headers=proxy, peer="127.0.0.1"):
        return personal_research_reader(audience=audience, peer=peer, headers=headers)

    assert ok("owner") and not ok("member") and not ok("public")
    assert not ok("owner", peer="192.168.50.15")
    proxy.replace_header("X-WireGuard-Device", "other")
    assert not ok("owner")
    proxy.replace_header("X-WireGuard-Device", "LAN")
    proxy.replace_header("X-WireGuard-Role", "visitor")
    assert not ok("owner")
    proxy.replace_header("X-WireGuard-Role", "owner")
    proxy["Sec-Fetch-Site"] = "cross-site"
    assert not ok("owner")
    del proxy["Sec-Fetch-Site"]
    missing_proof = Message()
    missing_proof["X-Forwarded-For"] = "192.168.50.15"
    assert not ok("owner", missing_proof)
    proxy.replace_header("X-WireGuard-Identity", "0123456789abcdef")
    assert ok("owner") and not ok("member") and not ok("public")
    assert not ok("owner", peer="192.168.1.19")
    proxy["X-WireGuard-Identity"] = "trusted-lan"
    assert not ok("owner")
    local = Message()
    assert not ok("owner", local, "::1")
    local["Host"] = "[::1]:8771"
    assert ok("owner", local, "::1")
    local["Origin"] = "https://unrelated.invalid"
    assert not ok("owner", local, "::1")
    del local["Origin"]
    local.replace_header("Host", "unrelated.invalid:8771")
    assert not ok("owner", local)
    for path in PERSONAL_RESEARCH_ROUTES:
        assert permitted_path(path, audience="owner")
        assert not permitted_path(path, audience="public") and not permitted_path(
            path, audience="member"
        )


def test_query_is_typed_bounded_and_has_no_paths_or_query_language():
    for request in (
        {"kind": "members", "dataset": "../../secrets"},
        {"kind": "records", "file": "/tmp/x"},
        {"kind":"profile","dataset":"physical:finlab:downloaded-datasets","member":"1","members_revision":"a"*24,"version":"b"*24,"field":"2330","position":"64"},
        {"kind":"topic","scope":"stock","topic":"holders","symbol":"0050","compare":"00980A","asof":"2026-11-25"},
        {"kind":"topic","scope":"stock","topic":"etf_composition","symbol":"0050","compare":"0050","asof":"2026-11-25"},
        {"kind": "topic", "scope": "market", "topic": "news", "asof": "2026-13-30"},
        {"kind": "topic", "scope": "stock", "topic": "holders", "asof": "2020-01-01"},
        {
            "kind": "topic",
            "scope": "market",
            "topic": "global_indices",
            "series": "/fake",
            "asof": "2020-01-01",
        },
    ):
        with pytest.raises(ValueError):
            research_library_query(urlencode(request))
    with pytest.raises(PermissionError):
        build_research_library(
            repo=Path("/"), query={"kind": "datasets"}, now=NOW, owner=False
        )
    with pytest.raises(ValueError):
        research_library_query("kind=topics&scope=stock&scope=market")
    for scope in ("market", "stock"):
        menu = build_research_library(
            repo=Path("/"),
            query={"kind": "topics", "scope": scope},
            now=NOW,
            owner=True,
        )
        keys={t["key"] for t in menu["topics"]}
        assert keys==({"calendar","news","institutions","sectors","macro","futures_night","global_indices","greeks","breadth","liquidations"}
                      if scope=="market" else {"holders","branches","etf_nav","etf_composition","governance","futures_oi"})
        assert all(t["group"] for t in menu["topics"])
    pair={"kind":"topic","scope":"stock","topic":"etf_composition","symbol":"00980A","compare":"00981A","asof":"2026-11-25"}
    assert research_library_query(urlencode(pair))==pair


def test_native_member_pages_are_bounded_and_search_index_is_revision_scoped(tmp_path,monkeypatch):
    from stockagent.live import tw_research_archive as a
    from stockagent.live.tw_research_catalog import Family
    rule=Family("owner",tmp_path/"tables"/"*" / "*.parquet","pattern")
    paths=tuple(tmp_path/"tables"/f"part-{i:03d}"/"MYfield.parquet.manifest.json" for i in range(190))
    calls=0;native=a._relative_label
    def count(p,prefix):
        nonlocal calls
        calls+=1;return native(p,prefix)
    monkeypatch.setattr(a,"_relative_label",count)
    n,p=a._member_page(paths,"g1",rule,"",128)
    assert (n,calls,len(p))==(190,62,62) and p[0]=={"index":128,"label":"part-128/MYfield"}
    n,p=a._member_page(paths,"g1",rule,"myfield",64)
    assert n==190 and calls==252 and p[0]["index"]==64
    assert a._member_page(paths,"g1",rule,"part-089/",0)[1][0]["index"]==89 and calls==252
    assert a._member_page(paths[1:],"g2",rule,"part-089/",0)[1][0]["index"]==88 and calls==441


def test_raw_rows_retain_native_grain_range_null_zero_and_do_not_allow_secret_or_changed_member(
    tmp_path,
):
    base = tmp_path / "data_tw_public"
    base.mkdir()
    (base / "dataset_manifest.json").write_text(
        json.dumps([{"name": "research_fixture"}])
    )
    original = base / "research_fixture.parquet"

    def write(p, add=0):
        pq.write_table(
            pa.table(
                {
                    "stock_id": ["2330", "0050"] * 40,
                    "date": [date(1996, 1, 2)] * 40 + [date(2026, 11, 25)] * 40,
                    "metric": [None, 0, *range(2, 79), 79 + add],
                    "secret_token": ["SENSITIVE"] * 80,
                }
            ),
            p,
            row_group_size=20,
        )

    write(original)
    q = {"dataset": "tw-public:research_fixture"}

    def run(kind, **kw):
        return build_archive(tmp_path, dict(q, kind=kind, **kw), owner=True)

    mem = run("members")
    q.update(
        member=mem["members"][0]["index"], members_revision=mem["members_revision"]
    )
    schema = run("columns")
    assert schema["available_dates"] == ["1996-01-02", "2026-11-25"]
    assert not next(x for x in schema["columns"] if x["key"] == "secret_token")[
        "can_read"
    ]
    q["version"] = schema["version"]
    a = run("records", field="metric")
    assert (
        len(a["rows"]) == 64
        and a["rows"][0]["state"] == "null"
        and a["rows"][1]["value"] == 0
    )
    b = run("records", field="metric", position=a["next_position"])
    assert [r["row"] for r in a["rows"] + b["rows"]] == list(range(1, 81)) and b[
        "next_position"
    ] is None
    old = run(
        "records", field="metric", start="1996-01-01", end="1996-01-02", symbol="2330"
    )
    assert len(old["rows"]) == 20 and old["rows"][0]["value"] is None
    assert run("records", field="secret_token")["status"] == "field_not_displayable"
    new = base / "replacement.parquet"
    write(new, 3)
    os.replace(new, original)
    assert run("records", field="metric")["status"] == "source_changed"
    outside = tmp_path / "other.parquet"
    original.rename(outside)
    original.symlink_to(outside)
    assert run("records", field="metric")["status"] == "redirected_member"


def test_registry_tracks_current_source_family_owner(tmp_path):
    # Full repository with the operations observer only; the website must
    # not import an operational daemon to obtain a list of analytical tables.
    from stockagent.live.tw_research_catalog import display_families

    try:
        from stockagent.live.source_event_index import inventory_rules
    except ModuleNotFoundError:
        pytest.skip(
            "optional independent acquisition daemon is not in the sealed web release"
        )
    expected = {r.owner: str(r.pattern) for r in inventory_rules(tmp_path)}
    assert {
        k: str(r.pattern) for k, r in display_families(tmp_path).items()
    } == expected


def test_registered_data_tw_public_mount_is_not_an_arbitrary_symlink(tmp_path):
    from stockagent.live.tw_research_archive import _admitted_parent

    target = tmp_path / "service_data/stockagent-live/data_tw_public"
    target.mkdir(parents=True)
    alias = tmp_path / "data_tw_public"
    alias.symlink_to(target, target_is_directory=True)
    assert _admitted_parent(tmp_path, alias / "foo.parquet")
    bad = tmp_path / "bad"
    bad.mkdir()
    (target / "nested").symlink_to(bad, target_is_directory=True)
    assert not _admitted_parent(tmp_path, alias / "nested" / "foo.parquet")
    alias.unlink()
    alias.symlink_to(bad, target_is_directory=True)
    assert not _admitted_parent(tmp_path, alias / "foo.parquet")


def test_reader_reuses_authenticated_snapshot_without_hiding_a_damaged_member(tmp_path):
    from stockagent.data.working_parquet import write_working_parquet
    from stockagent.live.tw_research_snapshot import verified_research_snapshot

    path=write_working_parquet(tmp_path/"observations.parquet",
        pa.table({"date":[date(2026,11,25)],"raw":[7]}))
    with verified_research_snapshot(path) as first:
        assert first.read(columns=["raw"]).to_pylist()==[{"raw":7}]
        member=first.members[0]
    with verified_research_snapshot(path) as second:
        assert first is second
    member.chmod(0o644);member.write_bytes(b"changed")
    with pytest.raises((OSError,ValueError)):
        with verified_research_snapshot(path):
            pytest.fail("a changed member cannot reuse the prior proof")
