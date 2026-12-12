import json
from datetime import date, timedelta
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_history_profile as hp
from stockagent.live.tw_research_archive import build_archive


def table(repo, data, *, finlab=False, name="fixture", group=41):
    if finlab:
        folder = repo / "data_finlab/datasets"
        ds = "physical:finlab:downloaded-datasets"
    else:
        folder = repo / "data_tw_public"
        ds = "tw-public:" + name
    folder.mkdir(parents=True, exist_ok=True)
    if not finlab:
        (folder / "dataset_manifest.json").write_text(json.dumps([{"name": name}]))
    path = folder / (name + ".parquet")
    pq.write_table(pa.table(data), path, row_group_size=group)

    def ask(kind, **q):
        return build_archive(repo, {"kind": kind, "dataset": ds, **q}, owner=True)

    members = ask("members")
    token = members["members_revision"]
    index = members["members"][0]["index"]
    ver = ask("columns", members_revision=token, member=index)["version"]

    def run(kind="profile", **q):
        return ask(kind, members_revision=token, member=index, **{"version": ver, **q})

    return path, run


def complete(call, **query):
    progress = []
    for _ in range(300):
        r = call(**query)
        if r.get("status") != "scanning":
            return r, progress
        assert r["complete"] is False and "profile" not in r
        progress.append(r["scan"]["processed_rows"])
    pytest.fail("selected logical table never reached its source boundary")


def test_full_source_cursor_exact_coverage_missing_dates_precise_values_and_hot_result(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(hp, "ROWS_PER_CALL", 17)
    monkeypatch.setattr(hp, "BATCH_SIZE", 4)
    d = date(2020, 1, 1)
    n = 160
    # Unsorted observation time; a sparse gap is empty, not zero. Large native integers stay exact strings.
    order = [*range(40, 80), *range(0, 40), *range(80, n)]
    times = [d + timedelta(days=(i if i < 80 else i + 1000)) for i in order]
    vals = [None if i in {1, 9} else 2**60 + i for i in order]
    path, call = table(
        tmp_path,
        {"date": times, "stock_id": ["2330"] * n, "metric": pa.array(vals, pa.int64())},
    )
    r, progress = complete(call, field="metric", symbol="2330")
    assert r["complete"] and r["scan"] == {"processed_rows": n, "total_rows": n}
    assert progress == sorted(set(progress)) and len(progress) > 2
    p = r["profile"]
    assert (p["rows"], p["valid_rows"], p["null_rows"], p["undated_rows"]) == (
        n,
        n - 2,
        2,
        0,
    )
    assert p["first"]["value"] == str(2**60) and p["last"]["value"] == str(
        2**60 + n - 1
    )
    assert p["first_physical"]["value"] == str(2**60 + 40)
    b = p["chart"]["buckets"]
    assert len(b) <= hp.BUCKET_LIMIT and sum(x["rows"] for x in b) == n
    assert (
        sum(x["observed_units"] for x in b) == n
        and sum(x["calendar_units"] for x in b) == 1160
    )
    assert any(x["rows"] == 0 and x["first"] is x["min"] is x["max"] is None for x in b)
    assert max(int(x["max"]) for x in b if x["max"]) == 2**60 + n - 1
    monkeypatch.setattr(
        hp.Profile, "step", lambda *_: pytest.fail("warm profile must not scan rows")
    )
    assert call(field="metric", symbol="2330") == r
    replaced = path.with_name("replacement.parquet")
    pq.write_table(
        pa.table({"date": [d], "stock_id": ["2330"], "metric": [3]}), replaced
    )
    os.replace(replaced, path)
    assert call(field="metric", symbol="2330")["status"] == "source_changed"


def test_cannot_mix_stocks_or_delivery_months_and_no_fake_missing_values(tmp_path):
    days = ["2026-01-01", "2026-01-02", "2026-01-03", None]
    _, call = table(
        tmp_path,
        {
            "date": days,
            "stock_id": ["2330", "2317", "2330", "2330"],
            "delivery_month": ["202601", "202601", "202602", "202602"],
            "metric": [0.0, float("nan"), None, 2.0],
        },
    )
    allrows = complete(call, field="metric")[0]["profile"]
    assert allrows["chart"] == {
        "kind": "none",
        "reason": "mixed_dimensions",
        "buckets": [],
    }
    subset = complete(call, field="metric", symbol="2330")[0]["profile"]
    assert (
        subset["rows"] == 3 and subset["null_rows"] == 1 and subset["undated_rows"] == 1
    )
    assert subset["chart"]["reason"] == "mixed_dimensions"
    only = complete(
        call, field="metric", symbol="2330", start="2026-01-01", end="2026-01-01"
    )[0]["profile"]
    assert (
        only["rows"] == only["valid_rows"] == 1
        and only["first"]["value"] == 0
        and only["unassigned_time_rows"] == 1
    )


def test_finlab_stock_column_quarters_and_records_have_identical_period_scope(tmp_path):
    cols = {
        "source_index": ["2013-Q1", "2013-Q2", "2014-Q1", "2014-Q2"],
        "2330": pa.array(
            [Decimal("1.2300"), None, Decimal("2.5000"), Decimal("-0.1000")],
            pa.decimal128(10, 4),
        ),
        "0050": [1, 2, 3, 4],
    }
    _, call = table(tmp_path, cols, finlab=True)
    for kind in ("profile", "records"):
        assert (
            call(kind, field="2330", symbol="0050")["status"] == "symbol_field_mismatch"
        )
    p = complete(call, field="2330", symbol="2330")[0]["profile"]
    assert (
        p["first"]["time"] == "2013-Q1"
        and p["first"]["value"] == "1.2300"
        and p["last"]["value"] == "-0.1000"
    )
    assert p["first"]["date"] is None and p["first"]["period_end"] == "2013-03-31"
    assert p["chart"]["bucket_unit"] == "quarter" and [
        b["rows"] for b in p["chart"]["buckets"]
    ] == [1, 1, 0, 0, 1, 1]
    q = dict(field="2330", symbol="2330", start="2013-03-01", end="2013-03-02")
    filtered = complete(call, **q)[0]["profile"]
    rows = call("records", **q)["rows"]
    assert (
        filtered["rows"] == len(rows) == 1
        and rows[0]["native_period"] == "2013-Q1"
        and rows[0]["date"] is None
    )
    assert rows[0]["period_end"] == filtered["end_date"] == "2013-03-31"


def test_flags_categories_hidden_undated_and_owner_only(tmp_path, monkeypatch):
    d = ["2026-01-01"] * 5
    _, call = table(
        tmp_path,
        {
            "date": d,
            "flag": [True, False, None, True, False],
            "class": ["up", "down", None, "bearer confidential", "up"],
            "secret_token": ["never expose"] * 5,
            "amount": [4, 8, 1, 0, 6],
        },
    )
    flag = complete(call, field="flag")[0]["profile"]
    assert flag["categories"]["exact"] and {
        v["value"]: v["rows"] for v in flag["categories"]["counts"]
    } == {True: 2, False: 2}
    group = complete(call, field="class")[0]["profile"]
    assert (group["valid_rows"], group["null_rows"], group["not_displayable_rows"]) == (
        3,
        1,
        1,
    )
    assert "confidential" not in str(group)
    assert call(field="secret_token")["status"] == "field_not_displayable"
    assert (
        complete(call, field="amount")[0]["profile"]["chart"]["reason"]
        == "unverified_time_grain"
    )
    assert call(field="amount", symbol="2330")["status"] == "no_symbol_axis"
    with pytest.raises(PermissionError):
        build_archive(tmp_path, {"kind": "profile"}, owner=False)
    monkeypatch.setattr(hp, "CATEGORY_LIMIT", 1)
    r = complete(call, field="class", start="2026-01-01")[0]["profile"]["categories"]
    assert r == {"exact": False, "min_distinct": 2, "counts": []}


def test_no_date_and_invalid_or_empty_ranges_never_create_rows(tmp_path):
    _, call = table(tmp_path, {"value": [0, None, -3]})
    assert call(field="value", start="2020-01-01")["status"] == "no_date_axis"
    p = complete(call, field="value")[0]["profile"]
    assert (
        p["rows"] == 3
        and p["first_last_order"] == "physical_row"
        and p["chart"]["reason"] == "no_date_axis"
    )


def test_timestamp_submicrosecond_order_and_native_offset_preserved(tmp_path):
    t = ["2026-02-02T08:00:00.000000002+08:00", "2026-02-02T00:00:00.000000001Z"]
    _, call = table(
        tmp_path, {"timestamp": t, "stock_id": ["2330"] * 2, "value": [2, 1]}
    )
    p = complete(call, field="value", symbol="2330")[0]["profile"]
    assert (
        p["first"]["value"] == 1
        and p["last"]["value"] == 2
        and p["last"]["time"] == t[0]
    )


def test_all_immutable_members_scanned_only_once_and_changed_source_fails_closed(
    tmp_path, monkeypatch
):
    from stockagent.data.partitioned_parquet import (
        ParquetSource,
        write_partitioned_table,
    )
    from stockagent.data_sync.cache_capacity import GenerationWriteBudget
    import pyarrow.parquet as parquet

    days = [date(2023, 12, 30), date(2023, 12, 31), date(2024, 1, 1), date(2025, 1, 1)]
    path = tmp_path / "partition.parquet"
    data = pa.table({"date": days, "stock_id": ["2330"] * 4, "value": [4, None, 2, 10]})
    with GenerationWriteBudget(1024**2) as budget:
        write_partitioned_table(
            data,
            path,
            source_identity={"test": "native_partition_profile"},
            write_budget=budget,
        )
    opens = []
    orig = parquet.ParquetFile.iter_batches

    def counted(f, *args, **kwargs):
        opens.append(tuple(kwargs.get("row_groups") or []))
        return orig(f, *args, **kwargs)

    monkeypatch.setattr(parquet.ParquetFile, "iter_batches", counted)
    monkeypatch.setattr(hp, "ROWS_PER_CALL", 1)
    monkeypatch.setattr(hp, "BATCH_SIZE", 1)

    def ask(**kw):
        with ParquetSource(path) as s:
            return hp.profile(
                s,
                dataset="test",
                date_col="date",
                dims=("stock_id",),
                symbol="2330",
                start=None,
                end=None,
                version="pinned",
                members_revision="revision",
                **kw,
            )

    p, steps = complete(ask, field="value")
    assert (
        len(steps) == 3
        and p["profile"]["valid_rows"] == 3
        and p["profile"]["rows"] == 4
    )
    assert len(opens) == 3, "resume must not rescan any physical group already consumed"
    assert ask(field="value") == p and len(opens) == 3
    # A file changing inside this request never produces even a partial statistical claim.
    replacement_path, call = table(
        tmp_path / "race",
        {"date": days, "stock_id": ["2330"] * 4, "value": [1, 2, 3, 4]},
    )
    step = hp.Profile.step

    def replace(s, snapshot):
        step(s, snapshot)
        os.utime(
            replacement_path,
            ns=(
                replacement_path.stat().st_atime_ns,
                replacement_path.stat().st_mtime_ns + 1_000_000,
            ),
        )

    monkeypatch.setattr(hp.Profile, "step", replace)
    blocked = call(field="value", symbol="2330")
    assert blocked["status"] == "source_changed" and "profile" not in blocked


def test_camel_case_stock_and_additional_contract_axes_are_never_pooled(tmp_path):
    _, call = table(
        tmp_path,
        {
            "trade_date": ["2024-04-01"] * 3,
            "StockID": ["2330", "2317", "2330"],
            "exchange_series_code": ["A", "A", "B"],
            "value": [1, 2, 3],
        },
    )
    p = complete(call, field="value", symbol="2330")[0]["profile"]
    assert p["rows"] == len(call("records", field="value", symbol="2330")["rows"]) == 2
    assert p["chart"]["kind"] == "none" and p["chart"]["reason"] == "mixed_dimensions"


def test_concurrent_poll_never_duplicates_active_scan_and_eviction_closes_reader(
    tmp_path, monkeypatch
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    d = date(2026, 1, 1)
    _, call = table(
        tmp_path,
        {"date": [d + timedelta(days=i) for i in range(9)], "value": list(range(9))},
    )
    started, allow = Event(), Event()
    original = hp.Profile.step
    work = []

    def wait_once(s, source):
        work.append(s)
        started.set()
        assert allow.wait(5)
        return original(s, source)

    monkeypatch.setattr(hp.Profile, "step", wait_once)
    monkeypatch.setattr(hp, "ROWS_PER_CALL", 3)
    with ThreadPoolExecutor(max_workers=1) as executor:
        task = executor.submit(call, field="value")
        assert started.wait(5)
        try:
            simultaneous = call(field="value")
            assert simultaneous["status"] == "scanning" and not simultaneous["complete"]
            assert "profile" not in simultaneous and len(work) == 1
        finally:
            allow.set()
        partial = task.result(timeout=8)
    assert partial["scan"]["processed_rows"] == 3 and work[0].reader is not None
    with hp._guard:
        work[0].used = 0
        hp._evict()
    assert work[0].reader is None


def test_provider_profiles_reuse_real_finmind_tej_news_receipts(tmp_path):
    # These fixtures publish native SQLite/member manifests and digest-coupled
    # Arrow bytes, not a mock provider_selection result.
    from test_tw_research_provider_archive import finmind, tej_desktop, news

    fin, _, price_path = finmind(tmp_path)
    tej, _, _ = tej_desktop(tmp_path)
    news(tmp_path)
    selections = {}
    for dataset, expected in ((fin, 2), (tej, 1), ("news:manifest:articles", 1)):

        def query(**q):
            return build_archive(tmp_path, {"dataset": dataset, **q}, owner=True)

        menu = query(kind="members")
        req = dict(
            members_revision=menu["members_revision"],
            member=menu["members"][0]["index"],
        )
        cols = query(kind="columns", **req)
        selected = req | {
            "kind": "profile",
            "version": cols["version"],
            "field": "value",
        }
        result = query(**selected)
        assert result["complete"] and result["profile"]["valid_rows"] == expected
        assert result["profile"]["rows"] == len(
            query(**(selected | {"kind": "records"}))["rows"]
        )
        if dataset == tej:
            assert (
                result["date_field"] == "mdate"
                and result["profile"]["first"]["value"] == "4.10"
            )
        selections[dataset] = selected
    price_path.write_bytes(b"damaged fixture")
    blocked = build_archive(tmp_path, {"dataset": fin, **selections[fin]}, owner=True)
    assert (
        blocked["status"] not in {"scanning", "observed"} and "profile" not in blocked
    )


def test_real_provider_grains_tej_company_and_finmind_reporting_month(
    tmp_path, monkeypatch
):
    """Admission itself is covered above. Exercise the observed native schemas with multiple dates/companies."""
    import hashlib
    from stockagent.live import tw_research_provider_archive as provider

    token = "a" * 24
    sources = {}
    for ds, fields in {
        "tej:api:TRAIL.AIND": {
            "coid": ["2330", "2317", "2330"],
            "mdate": ["2025-01-01", "2025-02-01", "2025-03-01"],
            "value": [11, 222, 33],
        },
        "finmind:sponsor:TaiwanStockMonthRevenue": {
            "stock_id": ["2330"] * 3,
            "date": ["2025-01-10", "2025-02-10", "2025-03-10"],
            "revenue_month": [12, 1, 2],
            "revenue_year": [2024, 2025, 2025],
            "value": [9, 7, 15],
        },
    }.items():
        p = tmp_path / (ds.split(":")[-1] + ".parquet")
        pq.write_table(pa.table(fields), p)
        sources[ds] = {
            "status": "observed",
            "source_path": p,
            "expected_sha": hashlib.sha256(p.read_bytes()).hexdigest(),
            "expected_rows": 3,
            "members_revision": token,
        }
    monkeypatch.setattr(
        provider, "provider_selection", lambda repo, q, **_options: sources[q["dataset"]]
    )
    for ds in sources:
        base = {"dataset": ds, "member": 0, "members_revision": token}
        cols = build_archive(tmp_path, dict(base, kind="columns"), owner=True)
        q = dict(base, version=cols["version"], field="value")

        def get(kind, **kw):
            return build_archive(tmp_path, dict(q, kind=kind, **kw), owner=True)

        one = get("profile", symbol="2330")["profile"]
        assert one["chart"]["kind"] == "numeric_envelope" and one["rows"] == len(
            get("records", symbol="2330")["rows"]
        )
        if ds.startswith("tej:"):
            assert (
                one["rows"] == 2
                and one["first"]["value"] == 11
                and one["last"]["value"] == 33
            )
            assert get("profile")["profile"]["chart"]["reason"] == "mixed_dimensions"
        else:
            assert one["rows"] == 3 and one["last"]["value"] == 15


def test_native_calendar_encodings_keep_clocks_and_ids_distinct():
    leap = hp.native_time("2024-02-29")
    d = {"dataset": "tw-public:fixture", "field": "交易日期"}
    for raw in ("2024/2/29", "民國113年2月29日", "113/02/29", "1130229", 1130229):
        assert hp.native_time(raw, **d) == leap
    assert hp.native_time("112/2/29", **d) is None
    assert hp.native_time("113/02/29") is None
    assert hp.native_time("1130229", **dict(d, field="source_index")) is None
    assert hp.native_time("2024/2/29 09:00:00.123456789", **d) == hp.native_time(
        "2024-02-29 09:00:00.123456789"
    )
    assert hp.native_time("民國113年第2季", **d) == hp.native_time("2024-Q2")
    assert hp.native_time("2024年02月", **d) == hp.native_time("2024-M02")
    assert hp.native_time(202402, dataset=d["dataset"], field="年月") == hp.native_time(
        "2024-M02"
    )
    yr = hp.native_time("民國113年")
    assert yr == hp.native_time(2024, **dict(d, field="year"))
    assert yr == (
        date(2024, 1, 1).toordinal(),
        date(2024, 12, 31).toordinal(),
        "",
        "year",
    )
    assert hp.native_time("2330") is None and hp.native_time(620820) is None


def test_blank_snapshot_is_not_a_financial_observation_but_zero_is(tmp_path):
    _, ask = table(
        tmp_path,
        {
            "date": ["2026-11-20"] * 4,
            "stock_id": ["2330"] * 4,
            "blank_text": ["", " ", None, " " * 5000],
            "count_text": ["", None, "0", None],
            "lots": [None, None, 0, None],
            "flag": [None, None, False, None],
            "nulls": pa.array([None] * 4, pa.float64()),
        },
    )

    def examine(field, **q):
        return complete(ask, field=field, **q)[0]["profile"]

    blank = examine("blank_text")
    assert (
        blank["valid_rows"],
        blank["not_displayable_rows"],
        blank["blank_string_rows"],
    ) == (2, 1, 3)
    assert (blank["nonblank_valid_rows"], blank["value_presence"]) == (
        0,
        "only_blank_strings",
    )
    assert blank["first"]["value"] == "" and blank["last"]["value"] == " "
    for field in ["lots", "count_text", "flag"]:
        good = examine(field)
        assert (good["nonblank_valid_rows"], good["value_presence"]) == (
            1,
            "observed_nonblank",
        )
    assert examine("nulls")["value_presence"] == "no_displayable_values"
    assert examine("lots", symbol="2317")["value_presence"] == "no_rows"


def test_whole_selected_period_mixed_numeric_and_text_counts_are_rows_not_prices(
    tmp_path,
):
    _, call = table(
        tmp_path,
        {
            "date": ["2024/02/28", "民國113年2月28日", "2024/3/1", "bad date"],
            "stock_id": ["2330", "2317", "2317", "2330"],
            "value": [0, 100, None, 11],
            "category": ["甲", "乙", None, "乙"],
        },
    )
    for field, reason in (("value", "mixed_dimensions"), ("category", "not_numeric")):
        p = complete(call, field=field)[0]["profile"]
        assert p["chart"]["reason"] == reason
        assert p["rows"] == 4 and p["unassigned_time_rows"] == 1
        c = p["coverage_chart"]
        assert (c["kind"], c["unit"], c["bucket_unit"]) == (
            "dated_row_counts",
            "source_rows",
            "day",
        )
        assert [
            (b["start"], b["rows"], b["valid_rows"], b["null_rows"])
            for b in c["buckets"]
        ] == [
            ("2024-02-28", 2, 2, 0),
            ("2024-02-29", 0, 0, 0),
            ("2024-03-01", 1, 0, 1),
        ]
        assert all(
            set(b).isdisjoint({"first", "last", "min", "max"}) for b in c["buckets"]
        )
        if field == "category":
            assert {x["value"]: x["rows"] for x in p["categories"]["counts"]} == {
                "甲": 1,
                "乙": 2,
            }
    one = complete(
        call, field="value", symbol="2330", start="2024-02-28", end="2024-02-29"
    )[0]["profile"]
    assert one["chart"]["kind"] == "numeric_envelope" and one["first"]["value"] == 0


def test_calendar_years_cover_intervals_not_fabricated_days(tmp_path):
    _, call = table(tmp_path, {"date": ["2022年", "民國113年"], "value": [3, 7]})
    p = complete(call, field="value")[0]["profile"]
    assert p["first"]["date"] is None and p["last"]["time"] == "民國113年"
    assert (p["last"]["period_start"], p["last"]["period_end"]) == (
        "2024-01-01",
        "2024-12-31",
    )
    assert p["chart"]["bucket_unit"] == "year" and [
        b["rows"] for b in p["chart"]["buckets"]
    ] == [1, 0, 1]
    p = complete(call, field="value", start="2024-05-03", end="2024-05-04")[0][
        "profile"
    ]
    assert p["rows"] == 1 and p["last"]["time"] == "民國113年"


def test_registered_multicolumn_report_period_and_symbol_share_filter_evidence(
    tmp_path,
):
    from stockagent.data.partitioned_parquet import ParquetSource

    dataset = "tw-public:twse_api_opendata_t187ap06_l_ci"
    path = tmp_path / "quarter.parquet"
    pq.write_table(
        pa.table(
            {
                "date": ["2026-11-11"] * 4,
                "年度": ["114", "114", "114", "bad"],
                "季別": ["1", "2", "2", "1"],
                "公司代號": [" 2330 ", "2317", "2330", "2330"],
                "value": [3, 80, 5, 99],
            }
        ),
        path,
    )
    with ParquetSource(path) as source:
        q = dict(
            dataset=dataset,
            field="value",
            date_col="date",
            dims=("年度", "季別"),
            symbol_field="公司代號",
            symbol="2330",
            start="2025-02-01",
            end="2025-06-30",
            version="fixture",
            members_revision="fixture",
        )

        def fetch(**opts):
            for _ in range(10):
                out = hp.profile(source, **q, **opts)
                if out.get("status") != "scanning":
                    return out
            pytest.fail("fixture did not finish")

        p = fetch(observation_columns=("年度", "季別"))["profile"]
        assert (
            p["rows"] == 2
            and p["unassigned_time_rows"] == 1
            and p["chart"]["bucket_unit"] == "quarter"
        )
        assert [b["last"] for b in p["chart"]["buckets"]] == [3, 5]
        assert (
            p["last"]["time_source_fields"] == {"年度": "114", "季別": "2"}
            and "114" in p["last"]["time"]
        )
        assert p["last"]["date"] is None and p["end_date"] == "2025-06-30"
        assert fetch(observation_columns=())["status"] == "no_date_axis"
        assert fetch()["profile"]["rows"] == 0
