"""Stock-news read model: exact relationship, clocks, versions and private DTO."""

from datetime import date, datetime
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts.index_tw_research_stock_news import index_archive, index_finmind
from scripts.probe_browser_runtime import browser_profile_launch_options
from stockagent.live.tw_research_library import build_research_library, research_library_query
from stockagent.live.tw_research_stock_news import INDEX_ABI, INDEX_ROOT, SCHEMA, read_stock_news


DAY = "2026-11-25"
PREVIOUS = "2005-01-03"
NOW = datetime.fromisoformat("2026-12-02T15:00:00+08:00")
RECEIVED = datetime.fromisoformat("2026-11-25T10:00:00+08:00")
URL = "https://example.com/news/shared"


class _Capacity:
    def check(self, reserve=0):
        assert reserve >= 0


def _write_parquet(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _archive(tmp):
    root = tmp / "data_news"
    gen = "versions/20261125T010000Z-a1234321"
    rows = []
    links = []
    for num, (url, day, title, symbol) in enumerate([
        (URL, DAY, "封存和 FinMind 同篇", "2330"),
        ("https://example.com/etf", DAY, "只屬於 0050", "0050"),
        ("https://example.com/private?token=SECRET", None, "日期不明", "2330"),
        ("https://example.com/older", PREVIOUS, "較早已收錄", "2330"),
        ("https://example.com/not-linked", DAY, "2330 雖在標題但無關聯", None),
    ]):
        key = hashlib.sha256(url.encode()).hexdigest()
        rows.append(dict(article_id=key, provider="原媒體", url=url, title=title, body="NEVER_EMIT_BODY",
                         published_at_utc=RECEIVED if num == 0 else None, observed_at_utc=RECEIVED,
                         available_at_utc=RECEIVED, publication_date=date.fromisoformat(day) if day else None,
                         publication_clock_status="source_timezone_aware" if num == 0 else "missing"))
        if symbol:
            links.append(dict(article_id=key, stock_id=symbol, metadata_provider="finlab"))
            links.append(dict(article_id=key, stock_id=symbol, metadata_provider="finmind"))
    parts = []
    counts = dict(documents=0, metadata_observations=0)
    for table, values in (("articles", rows), ("article_stocks", links)):
        rel = f"{gen}/{table}/part-000000.parquet"
        path = root / rel
        sha = _write_parquet(path, values)
        parts.append(dict(path=rel, table_name=table, sha256=sha, rows=len(values), bytes=path.stat().st_size))
        counts[table] = len(values)
    manifest = dict(generation=gen, state="ready", contract_version=2, parts=parts, row_counts=counts)
    proof = dict(state="verified", generation=gen, verified_at_utc=RECEIVED.isoformat(), parts_verified=len(parts),
                 bytes_verified=sum(p["bytes"] for p in parts), row_counts=counts,
                 manifest_content_sha256=hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest())
    (root / "manifest.json").write_text(json.dumps(manifest))
    (root / "verification.json").write_text(json.dumps(proof))
    return root / parts[0]["path"]


def _finmind(repo, title="標題來自更新後的 FinMind"):
    base = repo / "data_finmind" / "complement"
    name = "TaiwanStockNews"
    head = f"parquet/{name}/all/{DAY}"
    draft = base / head / "tmp.parquet"
    rows = [dict(date=DAY + " 09:00:10", stock_id=symbol, title=text, source="原媒體", link=url)
            for symbol, text, url in [("2330", title, "https://example.com/news/live"),
                                       ("2330", "同篇來源另標", URL + "?utm_source=x"),
                                       ("2330", title, "https://example.com/news/live"),
                                       ("23301", "代號前綴不可誤配", "https://example.com/news/other")]]
    sha = _write_parquet(draft, rows)
    final = draft.with_name(sha + ".parquet")
    draft.rename(final)
    receipt = base / f"receipts/{name}/all/{DAY}.json"
    receipt.parent.mkdir(parents=True, exist_ok=True)
    receipt.write_text(json.dumps(dict(dataset=name, data_id="", partition=DAY, status="complete",
                                      fetched_at_utc=RECEIVED.isoformat(), parquet_path=f"{head}/{final.name}",
                                      sha256=sha, rows=len(rows))))
    with sqlite3.connect(base / "queue.sqlite3") as queue:
        queue.execute("CREATE TABLE IF NOT EXISTS tasks(dataset,data_id,kind,partition,state,rows)")
        queue.execute("DELETE FROM tasks")
        queue.execute("INSERT INTO tasks VALUES(?,'','market_day',?,'complete',?)", (name, DAY, len(rows)))
    return receipt


def _get(repo, **options):
    return read_stock_news(repo, **(dict(symbol="2330", asof="2026-12-02", start=None, end=None,
                                        cursor=None, now=NOW, owner=True, limit=40) | options))


def test_index_and_pagination_keep_full_symbol_history_and_clock_proof(tmp_path):
    _archive(tmp_path)
    _finmind(tmp_path)
    folder = tmp_path / INDEX_ROOT
    folder.mkdir(parents=True)
    assert index_archive(tmp_path, folder, _Capacity())["relations"] == 4
    assert index_finmind(tmp_path, folder, _Capacity())["relations"] == 3
    with sqlite3.connect((folder / "finmind.sqlite3").as_uri() + "?mode=ro", uri=True) as con:
        assert con.execute("PRAGMA journal_mode").fetchone() == ("delete",)
    assert not (folder / "finmind.sqlite3-shm").exists()
    assert not index_archive(tmp_path, folder, _Capacity())["rebuilt"]
    assert index_finmind(tmp_path, folder, _Capacity())["partitions_updated"] == 0

    pages = []
    cursor = None
    while True:
        report = _get(tmp_path, cursor=cursor, limit=1)
        pages += report["items"]
        cursor = report["next_cursor"]
        if cursor is None:
            break
        assert len(pages) < 6
    assert [item["title"] for item in pages] == [
        "封存和 FinMind 同篇", "標題來自更新後的 FinMind", "較早已收錄", "日期不明"]
    assert [r["date"] for r in pages] == [DAY, DAY, PREVIOUS, None]
    assert pages[0]["source_time"].endswith("+08:00")
    assert pages[1]["clock_basis"] == "source_local_unverified"
    assert pages[-1]["url"] is None and pages[-1]["source_time"] is None
    assert not any(value in str(pages) for value in ("NEVER_EMIT_BODY", ".parquet", "SECRET"))
    history = _get(tmp_path, start="2005-01-01", end="2005-01-05")
    assert [r["title"] for r in history["items"]] == ["較早已收錄"]
    assert not history["includes_undated"]
    assert _get(tmp_path, symbol="0050")["items"][0]["title"] == "只屬於 0050"
    assert _get(tmp_path, asof="2026-11-24")["status"] == "not_observed"
    assert _get(tmp_path, symbol="2331")["status"] == "not_observed"

    first = _get(tmp_path, limit=1)["next_cursor"]
    _finmind(tmp_path, title="只有這一分區更正")
    assert index_finmind(tmp_path, folder, _Capacity())["partitions_updated"] == 1
    assert _get(tmp_path, cursor=first)["status"] == "source_changed"
    assert _get(tmp_path, limit=2)["items"][1]["title"] == "只有這一分區更正"
    with pytest.raises(ValueError, match="cursor"):
        _get(tmp_path, cursor="broken")


def test_missing_lane_does_not_claim_empty_and_invalid_archive_is_not_admitted(tmp_path):
    path = _archive(tmp_path)
    p = path.read_bytes()
    path.write_bytes(p[:100] + bytes([p[100] ^ 1]) + p[101:])
    folder = tmp_path / INDEX_ROOT
    folder.mkdir(parents=True)
    with pytest.raises(ValueError, match="verified bytes"):
        index_archive(tmp_path, folder, _Capacity())
    assert not (folder / "archive.sqlite3").exists()
    assert _get(tmp_path)["status"] == "unavailable"
    _finmind(tmp_path)
    index_finmind(tmp_path, folder, _Capacity())
    assert _get(tmp_path)["status"] == "partial"
    assert _get(tmp_path, symbol="6488")["status"] == "partial"
    assert _get(tmp_path)["items"]
    with pytest.raises(PermissionError):
        _get(tmp_path, owner=False)


def test_topic_parser_private_access_and_typed_security_scope(tmp_path):
    q = research_library_query("kind=stock_news&symbol=0050&asof=2026-12-02")
    assert q["symbol"] == "0050"
    assert build_research_library(repo=tmp_path, query=q, now=NOW, owner=True)["status"] == "unavailable"
    with pytest.raises(PermissionError):
        build_research_library(repo=tmp_path, query=q, now=NOW, owner=False)
    for invalid in ("&path=archive.sqlite3", "&symbol=2330", "&start=2026-12-03&end=2026-12-02"):
        with pytest.raises(ValueError):
            research_library_query("kind=stock_news&symbol=0050&asof=2026-12-02" + invalid)


def test_single_taipei_day_bridges_native_midnight_and_keeps_pagination(tmp_path):
    root = tmp_path / INDEX_ROOT
    root.mkdir(parents=True)
    aware = "source_timezone_aware"
    zone_unknown = "source_local_unverified"
    finishes = {
        "archive": [
            ("2026-12-01", "00:05:00.000000", "昨日 UTC，台北今天", "2026-12-01T16:05:00Z", aware, 1),
            ("2026-12-03", "18:20:00.000000", "來源明天，台北今天", "2026-12-03T00:20:00+14:00", aware, 2),
            ("2026-12-02", "00:30:00.000000", "台北隔天", "2026-12-02T16:30:00Z", aware, 3),
        ],
        "finmind": [
            ("2026-12-02", "11:22:00.000000", "來源今天，時區未核實", "2026-12-02 11:22:00", zone_unknown, 3),
            ("", "", "日期不明", None, "missing", 4),
        ],
    }
    for source, rows in finishes.items():
        with sqlite3.connect(root / (source + ".sqlite3")) as con:
            con.executescript(SCHEMA)
            for day, order, title, clock, basis, ref in rows:
                key = bytes([ref]) * 32
                con.execute("INSERT INTO item VALUES(?,?,?,?,?,?,?,?,?)",
                            (day, key, title, "媒體", URL, clock, basis, NOW.isoformat(), 0))
                con.execute("INSERT INTO link VALUES(?,?,?,?)", ("2330", day, order, key))
            con.execute("INSERT INTO meta VALUES(1,?)",
                        (json.dumps(dict(abi=INDEX_ABI, source=source, revision="a"*64, indexed_at=NOW.isoformat())),))
    selected = dict(asof="2026-12-03", now=datetime.fromisoformat("2026-12-03T20:00:00+08:00"),
                    start="2026-12-02", end="2026-12-02", limit=2)
    first = _get(tmp_path, **selected)
    assert [row["title"] for row in first["items"]] == ["來源明天，台北今天", "來源今天，時區未核實"]
    assert first["next_cursor"]
    second = _get(tmp_path, cursor=first["next_cursor"], **selected)
    assert [row["title"] for row in second["items"]] == ["昨日 UTC，台北今天"]
    assert not second["next_cursor"]
    assert all(row["date"] == selected["start"] for row in first["items"] + second["items"])


def test_browser_default_scroll_pagination_period_and_remembered_fold():
    api = pytest.importorskip("playwright.sync_api")
    root = Path(__file__).resolve().parents[1]
    baseline = root / "services/tw_day_trade_dashboard"
    files = Path(os.environ.get("TW_RESEARCH_UI_DIR", baseline))
    shell = re.sub(r"<script\b[^>]*src=[^>]*></script>", "", (files / "stock.html").read_text())
    calls = []
    host = "http://stock-news.test"

    def serve(route):
        u = urlsplit(route.request.url)
        if route.request.resource_type == "document":
            return route.fulfill(body=shell, content_type="text/html")
        if u.path != "/tw-day-trade/api/research-library":
            return route.abort()
        q = {key: v[0] for key, v in parse_qs(u.query).items()}
        if not q or q["kind"] != "stock_news":
            return route.fulfill(json=dict(contract="tw_research_library_v1", kind="topics", scope="stock", topics=[]))
        calls.append(q)
        today = q.get("start") == q["asof"] and q.get("end") == q["asof"]
        suffix = "今天的新聞" if today else ("更早的新聞" if q.get("cursor") else
                                           "篩選期間的文章" if q.get("start") else "所有歷史的新聞")
        symbol = q["symbol"]
        title = symbol + suffix + " <b>只是標題</b>"
        row = dict(title=title, date=q.get("start", DAY), url=URL,
                   publisher="原媒體", source="finmind", source_time="2026-12-01T16:05:06Z" if today else None,
                   clock_basis="source_timezone_aware", observed_at="2026-12-01T16:07:08Z")
        items = [row]
        if today:
            items.append({**row, "title": "時區不明但保留新聞", "source_time": "2026-12-02 10:11:12",
                          "clock_basis": "source_local_unverified"})
        return route.fulfill(json=dict(contract="tw_stock_news_v1", asof=q["asof"], symbol=symbol,
                                       start=q.get("start"), end=q.get("end"), status="verified",
                                       items=items, sources=[dict(key="finmind", label="FinMind 下載器")],
                                       next_cursor="next" if not q.get("cursor") and not q.get("start") else None))

    with api.sync_playwright() as runtime:
        if not Path(runtime.chromium.executable_path).is_file():
            pytest.skip("Chromium is not installed")
        browser = runtime.chromium.launch(**browser_profile_launch_options("cpu-2d"))
        context = browser.new_context(viewport={"width": 390, "height": 730}, timezone_id="America/Los_Angeles")
        page = context.new_page()
        page.clock.set_fixed_time(datetime.fromisoformat("2026-12-01T16:15:00+00:00"))
        page.route(host + "/**", serve)

        def context_for(symbol):
            page.evaluate("""symbol=>StockAgentResearchLibrary.context({page:'stock',symbol,day:'2026-11-25',
              plainTable:()=>document.createElement('table'),timeChart:()=>document.createElement('div')})""", symbol)

        def launch():
            page.goto(host + "/tw-day-trade/stock/")
            page.add_script_tag(path=str(root / "services/public_dashboards/dashboard-core.js"))
            for name in ("research-archive.js", "research-visuals.js", "research-library.js"):
                asset = files / name
                page.add_script_tag(path=str(asset if asset.is_file() else baseline / name))

        launch()
        context_for("2330")
        details = page.locator("#identity #stock-news")
        assert details.evaluate("e=>e.open")
        details.evaluate("e=>e.scrollIntoView({block:'start'})")
        api.expect(details.get_by_text("2330今天的新聞 <b>只是標題</b>")).to_be_visible()
        api.expect(details.locator("li time").first).to_have_text("2026/12/02 00:05:06 UTC+8")
        api.expect(details.locator("li small").first).to_have_attribute("title", "2026/12/02 00:07:08 UTC+8")
        api.expect(details.locator("li").nth(1)).to_contain_text("發稿時區未核實")
        api.expect(details.locator("li").nth(1)).not_to_contain_text("10:11:12")
        assert calls[0]["start"] == calls[0]["end"] == calls[0]["asof"] == "2026-12-02"
        assert details.get_by_role("button", name="今天").get_attribute("aria-pressed") == "true"
        details.get_by_role("button", name="所有歷史").click()
        api.expect(details.get_by_text("2330所有歷史的新聞 <b>只是標題</b>")).to_be_visible()
        page.locator("#stock-news-next").evaluate("e=>e.scrollIntoView({block:'center'})")
        api.expect(details.get_by_text("2330更早的新聞 <b>只是標題</b>")).to_be_visible()
        assert not details.locator("li b").count()
        assert details.locator("li a").first.get_attribute("rel") == "noopener noreferrer"
        assert any(q.get("cursor") == "next" and "start" not in q for q in calls)

        page.get_by_label("觀測起始日").fill("2005-01-01")
        page.get_by_label("觀測終止日").fill("2005-12-31")
        page.get_by_role("button", name="套用期間").click()
        details.evaluate("e=>e.scrollIntoView({block:'start'})")
        api.expect(details.get_by_text("2330篩選期間的文章 <b>只是標題</b>")).to_be_visible()
        assert any(q.get("start") == "2005-01-01" and q.get("end") == "2005-12-31" for q in calls)
        details.get_by_role("button", name="今天").click()
        api.expect(details.get_by_text("2330今天的新聞 <b>只是標題</b>")).to_be_visible()
        page.get_by_role("button", name="套用期間").click()
        details.evaluate("e=>e.scrollIntoView({block:'start'})")
        api.expect(details.get_by_text("2330篩選期間的文章 <b>只是標題</b>")).to_be_visible()

        context_for("0050")
        api.expect(details.get_by_text("0050篩選期間的文章 <b>只是標題</b>")).to_be_visible()
        assert texts_no_other_stock(details)
        details.locator(":scope > summary").click()
        n = len(calls)
        launch()
        context_for("0050")
        details.evaluate("e=>e.scrollIntoView({block:'start'})")
        assert not details.evaluate("e=>e.open")
        assert len(calls) == n
        page.clock.set_fixed_time(datetime.fromisoformat("2026-12-02T16:01:00+00:00"))
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        details.locator(":scope > summary").click()
        api.expect(page.locator("#stock-news-period")).to_contain_text("2026-12-03")
        api.expect(details.get_by_text("0050今天的新聞 <b>只是標題</b>")).to_be_visible()
        assert calls[-1]["start"] == calls[-1]["end"] == "2026-12-03"
        context.close()
        browser.close()


def texts_no_other_stock(details):
    return all("2330" not in value for value in details.locator("li a").all_text_contents())
