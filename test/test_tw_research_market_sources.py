"""Cross-source date, authority, pagination and source identity invariants."""

import hashlib
import gzip
import json
import os
import sqlite3
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.live import tw_research_market_sources as market


DAY = "2026-11-25"
NOW = datetime.fromisoformat("2026-11-25T16:00:00+08:00")


@pytest.mark.parametrize('wal', ['absent', 'active', 'appears_during_read'])
def test_finmind_readonly_partition_lookup_requires_a_stable_checkpoint(tmp_path, monkeypatch, wal):
    db = tmp_path/'queue.sqlite3'
    connection = sqlite3.connect(db)
    with connection:
        connection.execute('CREATE TABLE tasks(dataset,data_id,kind,partition,state,rows)')
        connection.execute("INSERT INTO tasks VALUES('TaiwanStockNews','','market_day',?,'complete',4)", (DAY,))
    connection.close()
    sidecar = tmp_path/'queue.sqlite3-wal'
    if wal == 'active':
        sidecar.write_bytes(b'uncheckpointed')
    original = sqlite3.connect
    fallback = []
    def readonly(connection_uri, **kwargs):
        if 'immutable=1' not in connection_uri:
            error = sqlite3.OperationalError('read-only directory cannot initialize WAL')
            error.sqlite_errorcode = sqlite3.SQLITE_CANTOPEN
            raise error
        fallback.append(True)
        if wal == 'appears_during_read':
            sidecar.write_bytes(b'concurrent update')
        return original(connection_uri, **kwargs)
    monkeypatch.setattr(market.sqlite3,'connect',readonly)
    if wal == 'absent':
        assert market._partition_days(tmp_path,'TaiwanStockNews') == [DAY]
    else:
        with pytest.raises(sqlite3.OperationalError):
            market._partition_days(tmp_path,'TaiwanStockNews')
    assert len(fallback) == int(wal != 'active')


def _section(repo, key, **opts):
    args = dict(day=DAY, now=NOW, owner=True, section=key, limit=3)
    args.update(opts)
    return market.build_market_source_observations(repo, **args)["sections"][0]


def _table(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def _json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


def _digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_private_selection_validates_scope_and_never_opens_sources_for_anonymous(
    tmp_path, monkeypatch
):
    def fail(*a, **k):
        pytest.fail("private source was accessed")

    monkeypatch.setattr(market, "_news", fail)
    r = market.build_market_source_observations(tmp_path, day=DAY, now=NOW)
    assert {s["key"] for s in r["sections"]} == set(market.SECTIONS)
    assert all(
        s["status"] == "restricted" and s["rows"] == s["series"] == []
        for s in r["sections"]
    )
    assert _section(tmp_path, "news", owner=1)["status"] == "restricted"
    for args in (
        {"end": "2026-11-26"},
        {"cursor": "v1~sectors~2026-11-25~2026-11-10"},
        {"limit": 0},
        {"series": "^GSPC"},
        {"start": "20261101"},
    ):
        with pytest.raises(ValueError):
            _section(tmp_path, "news", **args)


def test_announced_calendar_future_removals_cutoff_and_selected_dates(tmp_path):
    ds = "twse_api_holidayschedule_holidayschedule"

    def row(native, label, clock):
        return {
            "Date": native,
            "Name": label,
            "Description": "公告",
            "_source": "TWSE OpenAPI",
            "_dataset": ds,
            "_url": "https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule",
            "_downloaded_at_utc": clock,
        }

    previous, new = "2026-11-01T03:00:00+00:00", "2026-11-25T03:00:00+00:00"
    _table(
        tmp_path / "data_tw_public" / (ds + ".parquet"),
        [
            row("1151122", "已撤回", previous),
            row("1151220", "原名", previous),
            row("1151123", "新公告", new),
            row("1151220", "休市公告", new),
            row("1160101", "次年公告", new),
        ],
    )
    out = _section(tmp_path, "calendar")
    assert [r["label"] for r in out["rows"]] == ["新公告"]
    assert [r["date"] for r in out["upcoming"]] == ["2026-12-20", "2027-01-01"]
    assert _section(tmp_path, "calendar", end=DAY)["upcoming"] == []
    future = _section(tmp_path, "calendar", start="2026-12-01", end="2026-12-30")
    assert future["rows"] == [] and [r["label"] for r in future["upcoming"]] == [
        "休市公告"
    ]
    asof = _section(tmp_path, "calendar", day="2026-11-24", end="2026-12-30")
    assert [r["label"] for r in asof["upcoming"]] == ["原名"]


def test_t86_vintage_total_not_duplicate_symbols_or_implicitly_zero(tmp_path):
    ds = "twse_institutional_trades"

    def row(stamp, sym, qty, trust):
        return {
            "date": "2026-11-23",
            "證券代號": sym,
            "三大法人買賣超股數": qty,
            "投信買賣超股數": trust,
            "_dataset": ds,
            "_source": "TWSE",
            "_url": "https://www.twse.com.tw/rwd/zh/fund/T86?date=20261123&type=ALL",
            "_downloaded_at_utc": stamp,
        }

    early = "2026-11-23T06:00:00Z"
    late = "2026-11-25T07:00:00Z"
    a = row(late, "2330", "1,100", "-10")
    _table(
        tmp_path / "data_tw_public" / (ds + ".parquet"),
        [
            row(early, "3333", "2,000", "100"),
            a,
            a,
            row(late, "0050", "-100", "--"),
            row("2026-11-25T12:00:00Z", "bad", "5", "5"),
        ],
    )
    vals = {s["key"]: s for s in _section(tmp_path, "institutions")["series"]}
    assert vals["institution_total"]["series"][-1]["value"] == 1000
    assert (
        vals["institution_total"]["series"][-1]["symbol_count"] == 2
        and "institution_trust" not in vals
    )
    old = _section(tmp_path, "institutions", day="2026-11-24")
    assert (
        next(x for x in old["series"] if x["key"] == "institution_total")["series"][0][
            "value"
        ]
        == 2000
    )


def test_sector_price_not_total_return_and_date_quote_source_matches(tmp_path):
    ds = "twse_market_index"

    def row(day, name, px):
        return {
            "date": day,
            "指數": name,
            "收盤指數": px,
            "_source": "TWSE",
            "_dataset": ds,
            "_downloaded_at_utc": "2026-11-25T07:00:00Z",
            "_url": "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date="
            + day.replace("-", "")
            + "&type=IND",
        }

    rows = [
        row("2026-11-24", "半導體類指數", "350.35"),
        row(DAY, "半導體類指數", "360.33"),
        row(DAY, "加權股價報酬指數", "9999"),
        {**row(DAY, "食品類指數", "11"), "_url": "https://example.com/"},
    ]
    _table(tmp_path / "data_tw_public" / (ds + ".parquet"), rows)
    out = _section(tmp_path, "sectors", limit=1)
    assert len(out["series"]) == 1 and out["series"][0]["series"][0]["value"] == 360.33
    old = _section(tmp_path, "sectors", limit=1, cursor=out["next_cursor"])
    assert (
        old["series"][0]["series"][0]["date"] == "2026-11-24" and not old["next_cursor"]
    )


def _news_fixture(repo, day, rows, at):
    base = repo / "data_finmind/complement"
    ds = "TaiwanStockNews"
    path = base / "parquet" / ds / "all" / day / "tmp.parquet"
    _table(path, rows)
    sha = _digest(path)
    final = path.with_name(sha + ".parquet")
    path.rename(final)
    rec = {
        "dataset": ds,
        "data_id": "",
        "partition": day,
        "status": "complete",
        "fetched_at_utc": at,
        "parquet_path": str(final.relative_to(base)),
        "sha256": sha,
        "rows": len(rows),
    }
    target = base / "receipts" / ds / "all" / (day + ".json")
    _json(target, rec)
    conn = sqlite3.connect(base / "queue.sqlite3")
    try:
        conn.execute(
            "create table if not exists tasks(dataset,data_id,kind,partition,state,rows)"
        )
        conn.execute(
            "insert into tasks values(?,'','market_day',?,'complete',?)",
            (ds, day, len(rows)),
        )
        conn.commit()
    finally:
        conn.close()
    return target


def test_news_retained_clock_paging_reference_groups_and_source_urls(tmp_path):
    def r(s, title, link):
        return {
            "date": DAY + " 10:15:00",
            "stock_id": s,
            "title": title,
            "source": "媒體",
            "link": link,
        }

    path = _news_fixture(
        tmp_path,
        DAY,
        [
            r("2330", "同新聞", "https://media.example/a"),
            r("0050", "同新聞", "https://media.example/a"),
            r("2330", "其他", "javascript:bad"),
        ],
        "2026-11-25T04:00:00Z",
    )
    page = _section(tmp_path, "news", limit=1)
    other = _section(tmp_path, "news", limit=1, cursor=page["next_cursor"])
    rows = {r["label"]: r for r in page["rows"] + other["rows"]}
    assert rows["同新聞"]["symbols"] == ["0050", "2330"] and rows["其他"]["url"] is None
    assert not other["next_cursor"]
    before = _section(
        tmp_path, "news", now=datetime.fromisoformat("2026-11-25T09:00:00+08:00")
    )
    assert before["status"] == "not_observed" and not before["rows"]
    doc = json.loads(path.read_text())
    doc["sha256"] = "b" * 64
    _json(path, doc)
    assert _section(tmp_path, "news")["status"] == "unavailable"


def test_global_available_universe_not_featured_only_and_reject_wrong_provider_scope(
    tmp_path,
):
    root = tmp_path / "data_openBB"
    endpoint = "index.price.historical"
    p = (
        root
        / "compact_l1/index/price/historical/segments"
        / ("segment-" + "a" * 24 + ".parquet")
    )

    def row(sym, date, px):
        return {
            "date": date,
            "_scope_key": sym,
            "symbol": None,
            "close": px,
            "_retrieved_at": "2026-11-24T23:00:00Z",
            "_openbb_endpoint": endpoint,
            "_provider": "yfinance",
            "_query_json": json.dumps({"symbol": sym, "interval": "1d"}),
        }

    rows = [
        row("^GSPC", "2026-11-24", 123.0),
        row("^OTHER", "2026-11-24", 0.0),
        row("AAPL", "2026-11-24", 12.0),
        {
            **row("^FAKE", "2026-11-24", 13.0),
            "_query_json": json.dumps({"symbol": "^OTHER", "interval": "1d"}),
        },
    ]
    _table(p, rows)
    folder = root / "_state"
    folder.mkdir()
    c = sqlite3.connect(folder / "openbb_archive.sqlite3")
    c.execute(
        "create table l1_compaction_segments(output_path,output_bytes,output_rows,min_date,max_date,source_signature,endpoint,status)"
    )
    c.execute(
        "insert into l1_compaction_segments values(?,?,?,?,?,?,?,'success')",
        (
            str(p),
            p.stat().st_size,
            len(rows),
            "2026-11-24",
            "2026-11-24",
            "scope",
            endpoint,
        ),
    )
    c.commit()
    c.close()
    s = _section(tmp_path, "global_indices")
    assert [r["key"] for r in s["available_series"]] == ["^GSPC", "^OTHER"]
    assert [r["key"] for r in s["series"]] == ["^GSPC"]
    unfeatured = _section(tmp_path, "global_indices", series="^OTHER")["series"][0]
    assert unfeatured["series"][0]["value"] == 0 and "未標" in unfeatured["unit"]


def _published_cluster(repo, *, where=False, bad_sql=False, bad_inputs=False):
    import duckdb

    base = repo / "data_openBB"
    endpoint = "index.price.historical"
    view = "openbb_l1_index_price_historical"
    leaf = (
        base
        / "compact_l1/index/price/historical/segments"
        / ("segment-" + "c" * 24 + ".parquet")
    )
    row = {
        "date": "2026-11-23",
        "_scope_key": "^GSPC",
        "symbol": None,
        "close": 3002.9,
        "_retrieved_at": "2026-11-24T10:00:00Z",
        "_openbb_endpoint": endpoint,
        "_provider": "yfinance",
        "_query_json": json.dumps({"symbol": "^GSPC", "interval": "1d"}),
    }
    _table(leaf, [row])
    # A non-published file in the same directory is not an authorised source.
    _table(
        leaf.with_name("segment-" + "e" * 24 + ".parquet"),
        [{**row, "_scope_key": "^FAKE"}],
    )
    db = base / "openbb_l1.duckdb"
    inp = os.fsencode(leaf)
    h = hashlib.sha256(len(inp).to_bytes(8, "little") + inp).hexdigest()
    with duckdb.connect(str(db)) as con:
        con.execute(
            "create table l1_catalog(endpoint varchar,view_name varchar,query_state varchar,"
            "segment_count bigint, rows bigint, output_bytes bigint,source_files bigint,"
            "view_sql_signature varchar,view_input_signature varchar)"
        )
        con.execute(
            f"create view {view} as select * from read_parquet(['{leaf}'],union_by_name=true)"
            + (" where close>0" if where else "")
        )
        stored = con.execute(
            "select sql from duckdb_views() where view_name=?", [view]
        ).fetchone()[0]
        con.execute(
            "insert into l1_catalog values(?,?,?,?,?,?,?,?,?)",
            [
                endpoint,
                view,
                "published",
                1,
                1,
                leaf.stat().st_size,
                1,
                "0" * 64 if bad_sql else hashlib.sha256(stored.encode()).hexdigest(),
                "0" * 64 if bad_inputs else h,
            ],
        )
    report = base / "_state/l1_compaction_latest.json"
    _json(
        report,
        {
            "query_database": str(db),
            "endpoint_status": [
                {
                    "endpoint": endpoint,
                    "query_view_state": "published",
                    "view_name": view,
                    "active_segments": 1,
                    "compacted_rows": 1,
                    "output_bytes": leaf.stat().st_size,
                    "compacted_files": 1,
                }
            ],
        },
    )
    # Exactly the production read-only mount failure shape: WAL-mode main db
    # after a clean checkpoint has neither -wal nor -shm. It is mutable even
    # when both sidecars are missing and must not be opened as immutable.
    live = base / "_state/openbb_archive.sqlite3"
    con = sqlite3.connect(live)
    con.execute("pragma journal_mode=WAL")
    con.execute("create table live(n)")
    con.commit()
    con.close()
    assert not any(Path(str(live) + s).exists() for s in ("-wal", "-shm"))
    return db, report, leaf, live


def test_checkpointed_published_index_does_not_open_or_modify_live_sqlite(
    tmp_path, monkeypatch
):
    db, report, leaf, live = _published_cluster(tmp_path)
    before = [market.macro._stat(p) for p in (db, report, leaf, live)]

    def forbidden(*args, **kwargs):
        pytest.fail("mutable collector was opened")

    monkeypatch.setattr(market.sqlite3, "connect", forbidden)
    out = _section(tmp_path, "global_indices")
    assert out["status"] == "verified" and [
        r["key"] for r in out["available_series"]
    ] == ["^GSPC"]
    assert out["series"][0]["series"][-1]["value"] == 3002.9
    assert [market.macro._stat(p) for p in (db, report, leaf, live)] == before
    assert not any(Path(str(live) + s).exists() for s in ("-wal", "-shm"))


@pytest.mark.parametrize(
    "damage",
    ["receipts", "sql", "inputs", "unexpected_view", "duck_wal", "file_changed"],
)
def test_invalid_published_generation_never_falls_back_or_returns_partial_points(
    tmp_path, monkeypatch, damage
):
    db, report, leaf, _ = _published_cluster(
        tmp_path,
        where=damage == "unexpected_view",
        bad_sql=damage == "sql",
        bad_inputs=damage == "inputs",
    )
    monkeypatch.setattr(
        market.sqlite3,
        "connect",
        lambda *a, **k: pytest.fail("invalid publication fell back"),
    )
    if damage == "receipts":
        obj = json.loads(report.read_bytes())
        obj["endpoint_status"][0]["output_bytes"] += 1
        _json(report, obj)
    elif damage == "duck_wal":
        db.with_name(db.name + ".wal").write_bytes(b"active")
    elif damage == "file_changed":
        previous = market._index_catalog

        def change(sigs):
            symbols = previous(sigs)
            old = leaf.stat()
            os.utime(leaf, ns=(old.st_atime_ns, old.st_mtime_ns + 1_000_000))
            return symbols

        monkeypatch.setattr(market, "_index_catalog", change)
    out = _section(tmp_path, "global_indices")
    assert out["status"] == "unavailable" and not out["series"] and not out["rows"]


def test_futures_historical_receipts_do_not_substitute_far_or_settlement_price(
    tmp_path,
):
    ds = "taifex_daily_futures"
    d = "20261123"

    def r(m, price, v):
        return {
            "_dataset": ds,
            "_source": "TAIFEX OpenAPI",
            "_url": "https://openapi.taifex.com.tw/v1/DailyMarketReportFut",
            "_downloaded_at_utc": "2026-11-23T07:00:00Z",
            "Date": d,
            "Contract": "TX",
            "TradingSession": "盤後",
            "ContractMonth(Week)": m,
            "Last": price,
            "Volume": v,
            "SettlementPrice": "55",
        }

    _table(
        tmp_path / "data_tw_public" / (ds + ".parquet"),
        [
            r("202612", "--", "0"),
            r("202701", "22", "13"),
            {**r("202612", "77", "5"), "TradingSession": "一般"},
            {**r("202612", "30", "8"), "Contract": "MTX"},
            {**r("202612W2", "99", "5"), "Contract": "WEEK"},
            {**r("202612", "88", "2"), "Contract": "DAY", "TradingSession": "一般"},
        ],
    )
    s = _section(tmp_path, "futures_night", day="2026-11-24")
    assert [a["key"] for a in s["series"]] == ["tx_front_night_volume"]
    assert s["series"][0]["series"][0]["value"] == 0
    assert [p["key"] for p in s["available_series"]] == ["MTX", "TX"]
    small = _section(tmp_path, "futures_night", day="2026-11-24", series="MTX")
    assert {v["key"]: v["series"][0]["value"] for v in small["series"]} == {
        "mtx_front_night": 30,
        "mtx_front_night_volume": 8,
    }
    assert not _section(tmp_path, "futures_night", day="2026-11-24", series="DAY")[
        "series"
    ]


def test_greeks_recorded_model_paging_ignores_incomplete_tail_and_late_observation(
    tmp_path,
):
    d = "2026-11-24"
    at = "2026-11-24T02:05:00+00:00"
    clock = int(datetime.fromisoformat(at).timestamp()) * 10**9
    p = (
        tmp_path
        / "service_data/live/shioaji_taifex_volatility_simulation/calibrations.jsonl"
    )
    p.parent.mkdir(parents=True)
    base = {
        "trading_date": d,
        "recorded_at_utc": at,
        "decision_ts_ns": clock,
        "model_id": "black_scholes",
        "series": "TXO:202611",
        "strike": 34000,
        "session": "day",
    }
    data = b"".join(
        (
            json.dumps({**base, "straddle_delta": v, "strategy_id": f"model_{i}"})
            + "\n"
        ).encode()
        for i, v in enumerate([0.15, -0.25, 0.03])
    )
    p.write_bytes(data + b'{"uncommitted":')
    s = _section(tmp_path, "greeks", limit=1)
    assert s["rows"][0]["value"] == 0.03 and "gamma" not in s["rows"][0]
    p.write_bytes(data + b'{"uncommitted":1}\n')
    follow = _section(tmp_path, "greeks", limit=1, cursor=s["next_cursor"])
    assert follow["rows"][0]["value"] == -0.25
    before = _section(tmp_path, "greeks", day="2026-11-23")
    assert not before["rows"]


@pytest.mark.parametrize("sealed", [False, True])
def test_official_option_delta_is_receipted_chain_snapshot_not_straddle_or_trade_date(
    tmp_path,
    sealed,
):
    from stockagent.data.working_parquet import write_working_parquet

    root = tmp_path / "data_taifex_public_history"
    day = "2026-11-24"
    at = day + "T08:00:00+00:00"
    row = {
        "Contract": "TXO",
        "CallPut": "買權",
        "ContractMonth(Week)": "202612",
        "StrikePrice": "33000",
        "Delta": "0.12",
        "ContractSettlementDay": "20261216",
    }
    native = [
        row,
        {**row, "CallPut": "賣權", "Delta": "-0.88"},
        {**row, "Contract": "BAD"},
    ]
    body = json.dumps(native, ensure_ascii=False).encode()
    src = hashlib.sha256(body).hexdigest()
    raw = root / "raw/openapi/daily_options_delta" / (src + ".json.gz")
    raw.parent.mkdir(parents=True)
    raw.write_bytes(gzip.compress(body, mtime=0))
    path = root / "shards/openapi/daily_options_delta" / (src + ".parquet")
    rows = [
        dict(
            r,
            _source_path="/DailyOptionsDelta",
            _content_sha256=src,
            _captured_at_utc=at,
        )
        for r in native
    ]
    rows[-1]["_content_sha256"] = "b" * 64
    if sealed:
        path = write_working_parquet(path, pa.Table.from_pylist(rows))
    else:
        _table(path, rows)
    target = root / "receipts/openapi" / day / "daily_options_delta.json"
    _json(
        target,
        {
            "contract_version": 1,
            "source_url": "https://openapi.taifex.com.tw/v1/DailyOptionsDelta",
            "raw_path": str(raw.relative_to(root)),
            "raw_bytes": raw.stat().st_size,
            "raw_sha256": _digest(raw),
            "response_sha256": src,
            "response_bytes": len(body),
            "capture_date": day,
            "captured_at_utc": at,
            "status": "complete",
            "endpoint": "/DailyOptionsDelta",
            "normalized_path": str(path.relative_to(root)),
            "normalized_bytes": path.stat().st_size,
            "normalized_sha256": _digest(path),
            "rows": 3,
            "point_in_time_rule": "not_available_before_captured_at_utc",
        },
    )
    s = _section(tmp_path, "greeks", series="official_contract_delta", limit=1)
    other = _section(
        tmp_path,
        "greeks",
        series="official_contract_delta",
        limit=1,
        cursor=s["next_cursor"],
    )
    assert sorted(r["value"] for r in s["rows"] + other["rows"]) == [-0.88, 0.12]
    assert all(
        r["date_basis"] == "capture_date" and r["expiry"] == "2026-12-16"
        for r in s["rows"] + other["rows"]
    )
    assert not other["next_cursor"]
    with pytest.raises(ValueError, match="cursor interval"):
        _section(tmp_path,"greeks",series="official_contract_delta",limit=1,
                 start=day,cursor=s["next_cursor"])
    # A broken complete item must not erase an independently verified day.
    newer=root/"receipts/openapi/2026-11-25/daily_options_delta.json"
    newer.parent.mkdir(parents=True)
    newer.write_text("{bad")
    all_period=_section(tmp_path,"greeks",series="official_contract_delta",limit=3)
    assert all_period["status"]=="partial" and len(all_period["rows"])==2
    assert all_period["unverified_capture_dates"]==["2026-11-25"]
    newer.unlink()
    assert not _section(
        tmp_path, "greeks", series="official_contract_delta", day="2026-11-23"
    )["rows"]
    assert not _section(
        tmp_path,
        "greeks",
        series="official_contract_delta",
        day=day,
        now=datetime.fromisoformat(day + "T15:59:59+08:00"),
    )["rows"]
    # Complete receipts never silently turn into "no data". A cached projected
    # chain may not hide a replaced member or mutated original response.
    if sealed:
        from stockagent.data.partitioned_parquet import ParquetSource

        with ParquetSource(path) as snap:
            member = snap.members[0]
        member.chmod(0o644)
        member.write_bytes(b"corrupt")
    else:
        raw.write_bytes(gzip.compress(b"[]", mtime=0))
    broken = _section(tmp_path, "greeks", series="official_contract_delta")
    assert broken["status"] == "unavailable" and not broken["rows"]
    sticky = _section(tmp_path,"greeks",series="official_contract_delta",limit=1,cursor=s["next_cursor"])
    assert sticky["status"]=="source_changed" and not sticky["rows"]


def test_historical_model_delta_jumps_over_newer_blocks_without_assuming_trade_day_order(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(market, "_GREEK_SCAN", 2048)
    p = (
        tmp_path
        / "service_data/live/shioaji_taifex_volatility_simulation/calibrations.jsonl"
    )
    p.parent.mkdir(parents=True)

    def record(day):
        clock = int(datetime.fromisoformat(day + "T02:00:00Z").timestamp()) * 10**9
        return (
            json.dumps(
                {
                    "trading_date": day,
                    "decision_ts_ns": clock,
                    "recorded_at_utc": "2026-11-23T06:00:00Z",
                    "model_id": "m",
                    "series": "TXO",
                    "strike": 100,
                    "straddle_delta": 0.55,
                    "padding": "." * 100,
                }
            )
            + "\n"
        )

    rows = ["2026-10-05"] + ["2026-11-10"] * 60 + ["2026-10-05"] + ["2026-11-10"] * 65
    p.write_text("".join(map(record, rows)))
    out = _section(tmp_path, "greeks", start="2026-10-05", end="2026-10-05", limit=1)
    assert out["rows"][0]["date"] == "2026-10-05"
    next_page = _section(
        tmp_path,
        "greeks",
        start="2026-10-05",
        end="2026-10-05",
        limit=1,
        cursor=out["next_cursor"],
    )
    # A boundary block can be unprunable after consuming its only matching
    # row, but the next continuation must reach the other out-of-order entry.
    if not next_page["rows"]:
        next_page = _section(
            tmp_path,
            "greeks",
            start="2026-10-05",
            end="2026-10-05",
            limit=1,
            cursor=next_page["next_cursor"],
        )
    assert next_page["rows"][0]["record_offset"] < out["rows"][0]["record_offset"]


def test_macro_full_history_not_default_display_limit_and_reuses_frozen_asof(
    tmp_path, monkeypatch
):
    def native(_root, *, day, now, start, full_history):
        assert start is None and full_history and day == DAY and now == NOW
        return [
            {
                "key": "cpi",
                "status": "verified",
                "label": "CPI",
                "unit": "點",
                "series": [
                    {
                        "date": d,
                        "period": d[:7],
                        "value": 106.0,
                        "observed_at": NOW.isoformat(),
                    }
                    for d in ("1982-02-28", "2010-11-30", "2026-10-31")
                ],
            }
        ]

    monkeypatch.setattr(market.macro, "build_macro_observations", native)
    first = _section(tmp_path, "macro", end="2010-11-30", limit=1)
    older = _section(
        tmp_path, "macro", end="2010-11-30", limit=1, cursor=first["next_cursor"]
    )
    assert (
        first["series"][0]["series"][0]["date"] == "2010-11-30"
        and older["series"][0]["series"][0]["date"] == "1982-02-28"
    )
    gap = _section(tmp_path, "macro", start="2026-11-01", end="2026-11-20")
    assert gap["status"] == "not_observed" and not gap["next_cursor"]
    assert (gap["coverage"]["source_start"], gap["coverage"]["source_end"]) == (
        "1982-02-28",
        "2026-10-31",
    )
    assert gap["series"][0]["source_status"] == "verified"
    assert (
        gap["series"][0]["status"] == "not_observed"
        and gap["series"][0]["series"] == []
    )
