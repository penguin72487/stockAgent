from __future__ import annotations

from argparse import Namespace
from datetime import UTC, date, datetime
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from downloader import download_tw_public_data as twpub
from downloader import tw_research_official_reports as official
from scripts.classify_tw_public_2014_features import research_acceptance
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data.working_parquet import SourceWorkingCapacityDeferred


def _inventory_generation(path):
    with ParquetSource(path, verify_cache=False) as source:
        return (source.path, source.before, source.signatures)


class Response:
    def __init__(self, content: bytes, payload: object | None = None) -> None:
        self.content = content
        self._payload = payload

    def json(self) -> object:
        return self._payload


def _args() -> Namespace:
    return Namespace(mode="daily", refresh=False, timeout=5, verify_ssl=True,
                     retries=0, retry_backoff=0.0)


@pytest.mark.parametrize('mixed,option,exit_code', [(False, True, 75), (True, True, 1), (False, False, 1)])
def test_background_catalog_only_retries_an_exclusive_capacity_deferral(tmp_path, monkeypatch, mixed, option, exit_code):
    argv = ['downloader', '--mode', 'daily', '--datasets', 'gcis', 'fsc', '--output-dir', str(tmp_path)]
    if option:
        argv.append('--retry-working-capacity')
    monkeypatch.setattr(twpub.sys, 'argv', argv)
    monkeypatch.setattr(twpub, '_run_selected_downloads', lambda *_: [
        twpub.DownloadResult('gcis_open_data_catalog', 'failed', 0, None, message=SourceWorkingCapacityDeferred.REASON),
        twpub.DownloadResult('fsc_open_data_catalog', 'failed', 0, None,
                             message='invalid upstream response' if mixed else SourceWorkingCapacityDeferred.REASON),
    ])
    with pytest.raises(SystemExit) as exc:
        twpub.main()
    assert exc.value.code == exit_code
    receipt = json.loads((tmp_path/'download_summary.json').read_bytes())
    assert receipt['daily_close_ready'] is False
    assert len(receipt['working_capacity_deferred_datasets']) == (1 if mixed else 2)


def test_official_financial_statement_archive_reuses_verified_body_and_tracks_index_failure(tmp_path, monkeypatch):
    from scripts import stage_tw_etf_financial_statements as archive
    import requests

    root, out = tmp_path / "source", tmp_path / "out"
    (root / "state").mkdir(parents=True)
    paths = ["/nas/t78fun/2020/A00037_05_06_00636_202002.pdf",
             "/nas/t78fun/2020/A00037_05_06_00636_202001.pdf",
             "/nas/t78fun/2020/A00001_05_06_00636_202002.pdf"]
    checkpoint = root / "state/mops_etf_quarterly_filing_holdings.json"
    checkpoint.write_text(json.dumps({"filings": dict.fromkeys(paths, {"state": "parse_pending"})}))
    assert archive.stage(root, out, max_documents=1)["state"] == "waiting_for_filing_readback"
    checkpoint.write_text(json.dumps({"financial_statement_review_version": 1,
                                      "filings": dict.fromkeys(paths, {"state": "parse_pending"})}))
    calls, downloads = [], []
    name, body = "2020_02_A00037_D37.pdf", b"%PDF-1.4 example"
    expected_href = f'javascript:readfile2("D","A00037","{name}");'
    cells = ["A00037", "國泰投信", "00636", "", "測試", "109 年 第二季", "基金財務報告書", "", "", "",
             f"<a href='{expected_href}'>{name}</a>", str(len(body)), "109/08/14 14:15:16"]
    row = "<tr>" + "".join(f"<td>{s}</td>" for s in cells) + "</tr>"
    html = ("<table>" + row + "</table>").encode("cp950")
    with pytest.raises(ValueError):
        archive.catalog_documents(html.replace(b'"D","A00037"', b'"D","A00001"'), "A00037", 2020)

    def index(url, *, params, **_):
        issuer = params["co_id"]
        calls.append(issuer)
        if issuer == "A00001":
            raise requests.Timeout("timeout")
        return SimpleNamespace(status_code=200, headers={}, content=html, url=url)

    def fetch(file, _, *, issuer, expected_size):
        downloads.append((file, issuer, expected_size))
        return SimpleNamespace(content=body, url=f"https://doc.twse.com.tw/pdf/{name}")

    monkeypatch.setattr(archive, "_http_get", index)
    monkeypatch.setattr(archive, "_fetch_twse_fund_financial_report", fetch)
    first = archive.stage(root, out, max_documents=2)
    assert (first["archived"], first["matched_quarters"], first["catalog_no_match_quarters"],
            first["index_pending_quarters"]) == (1, 1, 1, 1)
    second = archive.stage(root, out, max_documents=2)
    assert second["archived_sha256"] == first["archived_sha256"]
    assert calls == ["A00001", "A00037"] and downloads == [(name, "A00037", len(body))]
    # Same length corruption cannot borrow an old successful readback.
    (out / name).write_bytes(b"x" * len(body))
    third = archive.stage(root, out, max_documents=2)
    assert third["archived_bytes"] == len(body) and len(downloads) == 2
    assert (out / name).read_bytes() == body


def test_exchange_financial_index_matches_blank_ticker_without_confusing_sibling_funds():
    from scripts.stage_tw_etf_financial_statements import statement_matches
    from downloader.tw_etf_sitca import normalize_fund_name

    name = normalize_fund_name("中國信託全球收益ETF傘型證券投資信託基金之中國信託低碳債券ETF基金")
    base = {"quarter": 2, "issuer": "A00026", "symbol": "", "fund_name": "中國信託全球收益ETF傘型基金之中國信託低碳債券 ETF證券投資信託基金"}
    accepts = lambda item: statement_matches(item, "A00026", "00884B", 2, name)
    assert accepts(base) and accepts({**base, "fund_name": "中國信託全球收益ETF傘型基金"})
    for wrong in ({"symbol": "00882"}, {"quarter": 4}, {"issuer": "A00005"},
                  {"fund_name": "中國信託全球收益ETF傘型基金之中國信託恒生高股息ETF基金"}):
        assert not accepts({**base, **wrong})


def test_idle_yuanta_preparation_requires_same_day_accepted_working_generation(tmp_path):
    from scripts.stage_yuanta_etf_responses import historical_preparation_complete

    name = twpub.OFFICIAL_ETF_ISSUER_HOLDINGS.name
    progress = tmp_path / "state" / (name + ".progress.json")
    payload = dict(scheduled=17, queried=17, remaining=0, failed_waiting_retry=0, funds_without_verified_dates=[],
                   observed_at_utc="2026-12-01T12:00:00+00:00", rows=134)
    twpub._write_json(progress, payload)
    pointer = tmp_path / (name + ".parquet.source.json")
    pointer.write_bytes(b"readable head")
    spool = tmp_path / "spool"
    twpub._write_json(spool / "accepted.json", dict(prepared_keys=0, working_rows=134,
                     working_head_sha256=hashlib.sha256(pointer.read_bytes()).hexdigest()))
    now = datetime(2026, 12, 1, 13, tzinfo=UTC)
    assert historical_preparation_complete(tmp_path, spool, now)
    assert not historical_preparation_complete(tmp_path, spool, now.replace(hour=16))
    twpub._write_json(progress, {**payload, "remaining":1})
    assert not historical_preparation_complete(tmp_path, spool, now)
    twpub._write_json(progress, payload)
    pointer.write_bytes(b"replacement")
    assert not historical_preparation_complete(tmp_path, spool, now)


def test_exchange_statement_reuses_original_only_at_the_same_publication_and_digest(tmp_path):
    from scripts.stage_tw_etf_financial_statements import ENDPOINT, retained_statement

    published = "2021-08-11T14:06:43+08:00"
    data = b"%PDF-held source"
    raw = tmp_path / "raw/mops_etf_quarterly_filing_holdings/2021-06-30/bond.pdf"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    doc = {"issuer":"A00026", "year":2021, "catalog_uploaded_at_roc":"110/08/11 14:06:43", "catalog_size_bytes":len(data)}
    url = ENDPOINT + "?step=1&colorchg=1&co_id=A00026&year=110&mtype=D&CK=4&fund_no="
    rec = {"raw_file":"2021-06-30/bond.pdf","sha256":digest,"alternate_source_url":url,
           "observed_at_utc":"2025-09-09T01:02:03+00:00"}
    assert retained_statement(tmp_path, doc, [(rec,digest,published)]) == (data,url,rec["observed_at_utc"])
    for changes in ({"issuer":"A00022"}, {"catalog_uploaded_at_roc":"110/08/12 14:06:43"}, {"catalog_size_bytes":199}):
        assert retained_statement(tmp_path, {**doc,**changes}, [(rec,digest,published)]) is None
    raw.write_bytes(b"x" * len(data))
    assert retained_statement(tmp_path, doc, [(rec,digest,published)]) is None


def test_bond_financial_statement_balances_keep_raw_units_and_observation_period():
    from downloader.tw_etf_financial_supplement import BOND_STATEMENTS, _balance_cells

    for (symbol, period), (_, _, _, _, reviewed, bonds, nav, count) in BOND_STATEMENTS.items():
        positions = _balance_cells(symbol, period, reviewed)
        securities = [r for r in positions if r["asset_type"] == "bond"]
        assert len(positions) == count and sum(r["market_value_twd"] for r in positions) == nav
        assert sum(r["market_value_twd"] for r in securities) == bonds
        if symbol == "00884B":
            assert len({r["asset_symbol"] for r in securities}) == len(securities)
            assert all(r["asset_symbol"] and len(r["asset_symbol"]) == 12 for r in securities)
        else:
            assert all(r["asset_symbol"] is None for r in securities)


def test_yuanta_preparation_and_committed_table_share_one_source_request(tmp_path, monkeypatch):
    import requests
    from stockagent.live import market_status
    from downloader.yuanta_response_spool import YuantaResponseSpool

    day, current = date(2024, 1, 11), date(2024, 1, 12)
    root, stash = tmp_path / "working", tmp_path / "stage"
    root.mkdir()
    monkeypatch.setenv("STOCKAGENT_YUANTA_ETF_RESPONSE_SPOOL", str(stash))
    monkeypatch.setattr(twpub, "_snapshot_as_of_date", lambda: current.isoformat())
    monkeypatch.setattr(twpub, "_validated_taiex_session_dates", lambda *a: ({day}, {}))
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *a, **kw: SimpleNamespace(status="actual_open"))
    monkeypatch.setattr(twpub, "_yuanta_portfolio_windows", lambda *a: ({"0050": (day, day)}, []))
    calls = []
    body = json.dumps({"PCF": {"markcd":"0050", "fundid":"123", "trandate":"20240110", "anndate":"20240111"},
        "FundWeights":{"Summary":{"code":"123"}, "StockWeights":[{"code":"2330","name":"台積電","weights":46.76,"qty":1000}]},
        "InKind": None, "Cash": None, "Memo": None}).encode()
    def http(url, *, params, **opts):
        calls.append(params["date"])
        return SimpleNamespace(url=requests.Request("GET", url, params=params).prepare().url, content=body)
    monkeypatch.setattr(twpub, "_http_get", http)
    args = Namespace(prepare_issuer_responses=True, mode="daily", start_date=str(day), end_date=str(current), refresh=False,
                     skip_raw=True, date_workers=1, max_dates=4, max_background_seconds=5, timeout=5, verify_ssl=True, retries=0, retry_backoff=0)
    spec = twpub.OFFICIAL_ETF_ISSUER_HOLDINGS
    result = twpub._download_etf_issuer_holdings(spec, args, root)
    assert result.failed_dates == 0 and calls == ["20240111"]
    stash_data = YuantaResponseSpool(stash)
    assert len(stash_data.keys()) == 1 and not list(root.iterdir())
    twpub._download_etf_issuer_holdings(spec, args, root)
    args.prepare_issuer_responses, args.skip_raw = False, False
    result = twpub._download_etf_issuer_holdings(spec, args, root)
    assert calls == ["20240111"] and result.rows == 1 and stash_data.keys() == {}
    assert twpub.collect_parquet(root / (spec.name+".parquet"), lambda t:t.select("asset_symbol","quantity")).rows() == [("2330", 1000)]


def test_sitca_selectors_subfund_and_reported_units():
    from downloader.tw_etf_sitca import PREFIX, holdings
    selection = "".join(f'<select name="{PREFIX}{key}"><option selected value="{v}">{v}</option></select>'
                        for key, v in (("ddlQ_YM", "202309"), ("ddlQ_Comid", "A0037")))
    header = ("基金名稱","標的種類","標的代號 或 Bloomberg Isin Code","標的名稱","金額",
              "擔保機構**","次順位債券**","受益權單位數***","占基金淨資產價值 之比例(%)")
    html = ("基金投資明細-季占基金淨資產價值1%以上"+selection+"<table><tr>"
            +"".join(f"<th>{v}</th>" for v in header)+"</tr><tr><td rowspan='1'>國泰範例單日反向1倍基金</td>"
            +"".join(f"<td>{v}</td>" for v in ("國內上市","2330","台積電","12,000","","","0","2.40"))
            +"</tr><tr><td>合計</td><td>2.40</td></tr></table>").encode()
    filing = {"date":"2023-09-30","fund_name":"國泰測試傘型證券投資信託基金之國泰範例單日反向1倍證券投資信託基金",
              "fund_symbol":"00600R","manager_code":"A00037"}
    result = holdings(html,filing)
    assert len(result)==1 and result[0]["asset_symbol"]=="2330" and result[0]["quantity"] is None
    assert result[0]["source_reported_amount"]==12000 and result[0]["market_value_twd_thousands"] is None
    assert result[0]["holding_weight_pct"]==Decimal("2.40") and result[0]["source_report_date"] is None
    with pytest.raises(ValueError,match="manager"):
        holdings(html,{**filing,"manager_code":"A00005"})
    with pytest.raises(ValueError,match="unique"):
        holdings(html,{**filing,"fund_name":filing["fund_name"].replace("反向1倍","正向2倍")})


def test_identical_catalog_manifest_does_not_hide_last_committed_batch(tmp_path):
    path = tmp_path / "dataset_manifest.json"
    twpub._write_json(path, [{"name": "official-holdings"}], preserve_if_equal=True)
    first = path.stat()
    twpub._write_json(path, [{"name": "official-holdings"}], preserve_if_equal=True)
    assert path.stat().st_ino == first.st_ino
    assert path.stat().st_mtime_ns == first.st_mtime_ns
    twpub._write_json(path, [{"name": "new-manifest"}], preserve_if_equal=True)
    assert json.loads(path.read_bytes()) == [{"name": "new-manifest"}]


def test_yuanta_backs_off_only_its_own_origin_and_honors_retry_after(tmp_path, monkeypatch):
    import threading

    from requests import Response

    monkeypatch.setenv("STOCKAGENT_RATE_LIMIT_DIR", str(tmp_path))
    monkeypatch.setattr(twpub, "_RATE_LIMITER", None)
    monkeypatch.setattr(twpub, "_YUANTA_ETF_LIMITER", None)
    yuanta_url = twpub.OFFICIAL_ETF_ISSUER_HOLDINGS.url
    issuer = twpub._tw_public_request_limiter(yuanta_url)
    exchange = twpub._tw_public_request_limiter("https://mopsov.twse.com.tw/")
    response = Response()
    now = datetime(2026, 11, 26, 6, 0, tzinfo=UTC)
    response.headers["Retry-After"] = "Thu, 26 Nov 2026 06:20:00 GMT"
    delay = twpub._yuanta_cooldown_seconds(response, now, 60)
    assert delay == 1200
    issuer.defer(delay)
    assert issuer.remaining_delay_seconds() > 1190
    assert exchange.remaining_delay_seconds() == 0
    response.headers["Retry-After"] = "2"
    assert twpub._yuanta_cooldown_seconds(response, now, 60) == 2
    cancelled = threading.Event()
    cancelled.set()
    with pytest.raises(twpub.RateLimitWaitCancelled):
        twpub._http_get(yuanta_url, timeout=1, verify_ssl=True, retries=0, cancel_event=cancelled)


def test_yuanta_uses_measured_timeouts_to_adjust_parallelism():
    previous = {"active_worker_limit": 20, "start_slots": 223, "read_timeouts": 191}
    assert twpub._yuanta_worker_limit(20, previous) == 10
    assert twpub._yuanta_worker_limit(3, previous) == 3
    recovered = {"active_worker_limit": 10, "start_slots": 223, "read_timeouts": 3}
    assert twpub._yuanta_worker_limit(20, recovered) == 12
    assert twpub._yuanta_worker_limit(20, {**recovered, "start_slots": 1}) == 10


def test_yuanta_interleaves_distant_history_without_dropping_or_duplicating_keys():
    work = [(date(2020, 1, day), "0050") for day in range(11, 0, -1)]
    ordered = list(twpub._yuanta_historical_order(work))
    assert [pair[0].day for pair in ordered[:4]] == [1, 11, 4, 9]
    assert sorted(ordered) == sorted(work)
    assert list(twpub._yuanta_historical_order(work[:1])) == work[:1]


def test_fubon_bond_replacement_verifies_portfolio_date_count_and_total():
    raw = ("""<p>00696B 富邦美債20年</p><p>資料日期：2021/12/30</p><p>基金淨資產(新台幣) 229,167</p>
    <table><tr><th>債券代碼</th><th>債券名稱</th><th>面額</th><th>金額</th><th>權重(%)</th></tr>
    <tr><td>US912810SE91</td><td>T 3 3/8 11/15/48</td><td>100</td><td>2,750</td><td>1.2</td></tr>
    <tr><td>債券合計</td><td></td><td></td><td>2,750</td><td></td></tr></table>
    <table><tr><td>成分債券檔數</td><td>1</td><td>2</td><td>-1</td></tr></table>
    """).encode()
    filing = {"date": "2021-12-31", "fund_symbol": "00696B", "manager_code": "A00010", "market": "tpex"}
    portfolio = date(2021, 12, 30)
    row, = official.fubon_bond_holdings(raw, filing, portfolio)
    assert row["market_value_twd_thousands"] == Decimal("2.750")
    assert row["source_portfolio_date"] == "2021-12-30"
    with pytest.raises(ValueError, match="portfolio date"):
        official.fubon_bond_holdings(raw, filing, date(2021, 12, 31))
    with pytest.raises(ValueError, match="official total"):
        official.fubon_bond_holdings(raw.replace(b"<td>2,750</td><td></td>", b"<td>2,751</td><td></td>"), filing, portfolio)


def test_uob_replacement_uses_the_embedded_portfolio_day_and_bond_section():
    from openpyxl import Workbook

    book = Workbook()
    for row in (
        ("大華優利美A債15（證劵代碼：00984B）2026/10/02",),
        ("基金資產", "資料日期：2026/09/30"),
        ("基金淨資產價值(元)", "NT$ 10,000"),
        ("成分檔數", 1),
        ("債券",),
        ("債券代號", "債券名稱", "持股權重(%)", "面額", "市值(元)"),
        ("US79466LAX29", "CRM 6.7 03/15/66", 10.00, "1,100", "NT$ 1,000"),
        (None,),
        ("備註",),
    ):
        book.active.append(row)
    payload = io.BytesIO()
    book.save(payload)
    filing = {"date": "2026-09-30", "fund_symbol": "00984B"}
    records = official.uobam_bond_holdings(payload.getvalue(), filing, date(2026, 10, 2))
    assert records[0]["market_value_twd_thousands"] == Decimal(1)
    assert records[0]["quantity_unit"] == "face_value_as_reported"
    with pytest.raises(ValueError, match="portfolio date"):
        official.uobam_bond_holdings(payload.getvalue(), {**filing, "date": "2026-09-29"}, date(2026, 10, 2))


def test_kgi_replacement_checks_date_identity_and_full_bond_count():
    from zipfile import ZipFile

    from openpyxl import Workbook

    book = Workbook()
    book.active.title = "申購買回清單公告"
    book.active.append(("(2026/09/30)每受益權單位淨資產價值(元)", "NT$31.12"))
    bonds = book.create_sheet("債券")
    bonds.append(("債券代碼", "債券名稱", "面額", "市值", "持債比例%"))
    bonds.append(("AL4448984", "HPE 6.35 10/15/45", 2850000, 2709238.5, 1.87))
    profile = book.create_sheet("持債特性")
    profile.append((None, "成分債券檔數"))
    profile.append(("凱基10年期以上科技業公司債券ETF基金", 1))
    profile.append(("彭博指數", 2))

    def payload():
        original, output = io.BytesIO(), io.BytesIO()
        book.save(original)
        # This reproduces the issuer's incorrect declared dimensions.
        with ZipFile(original) as source, ZipFile(output, "w") as target:
            for name in source.namelist():
                contents = source.read(name)
                if name == "xl/worksheets/sheet2.xml":
                    contents = contents.replace(b'<dimension ref="A1:E2"', b'<dimension ref="A1"')
                target.writestr(name, contents)
        return output.getvalue()

    filing = {"date": "2026-09-30", "fund_symbol": "00750B", "fund_name": "凱基10年期以上科技業公司債券ETF證券投資信託基金"}
    row, = official.kgi_bond_holdings(payload(), filing, date(2026, 10, 2))
    assert row["source_market_value"] == Decimal("2709238.5")
    assert row["holding_weight_pct"] == Decimal("1.87")
    assert row["market_value_twd_thousands"] is None
    with pytest.raises(ValueError, match="portfolio date"):
        official.kgi_bond_holdings(payload(), {**filing, "date": "2026-09-29"}, date(2026, 10, 2))
    profile["B2"] = 2
    with pytest.raises(ValueError, match="declared row count"):
        official.kgi_bond_holdings(payload(), filing, date(2026, 10, 2))


def test_gcis_catalog_skips_complete_resources_and_keeps_corrections(
    tmp_path: Path, monkeypatch,
) -> None:
    dataset_ids = [str(UUID(int=i + 1)).upper() for i in range(100)]
    resource_id = str(UUID(int=1001)).upper()
    catalog = "<ul>" + "".join(
        f'<li><a href="/od/detail?oid={oid}">資料{i}</a>'
        '<span class="date">2026/09/18</span></li>'
        for i, oid in enumerate(dataset_ids)
    ) + "</ul>"
    detail = (
        f'<table><tr><td>2010年01月</td><td><a onclick="showDialog(\'/od/file?oid={resource_id}\')">'
        "CSV</a></td></tr></table>"
    )
    version = [b"month,value\n201001,1\n"]
    calls: list[str] = []

    def get(url: str, _args: Namespace) -> Response:
        calls.append(url)
        if url == twpub.GCIS_CATALOG_URL:
            return Response(catalog.encode())
        if url == twpub.GCIS_DETAIL_URL.format(oid=dataset_ids[0]):
            return Response(detail.encode())
        if url.startswith("https://data.gcis.nat.gov.tw/od/detail?"):
            return Response(b"<html><body>No CSV</body></html>")
        if url == twpub.GCIS_FILE_URL.format(oid=resource_id):
            return Response(version[0])
        raise AssertionError(url)

    monkeypatch.setattr(twpub, "_catalog_get", get)
    spec = next(s for s in twpub.ADDITIONAL_OFFICIAL_CATALOGS if s.kind == "gcis_catalog")
    first = twpub._download_gcis_catalog(spec, _args(), tmp_path)
    assert first.status == "ok"
    assert first.fetched_dates == 1
    assert len(calls) == 102
    raw_files = list((tmp_path / "raw" / spec.name).rglob("*.csv"))
    assert len(raw_files) == 1 and raw_files[0].read_bytes() == version[0]

    state_path = tmp_path / "state" / f"{spec.name}.json"
    prior_state = state_path.read_bytes()
    prior_inventory = _inventory_generation(tmp_path / f"{spec.name}.parquet")
    calls.clear()
    second = twpub._download_gcis_catalog(spec, _args(), tmp_path)
    assert second.status == "up_to_date"
    assert calls == [twpub.GCIS_CATALOG_URL]
    assert state_path.read_bytes() == prior_state
    assert _inventory_generation(tmp_path / f"{spec.name}.parquet") == prior_inventory

    state = json.loads(state_path.read_text())
    state["datasets"][dataset_ids[0]]["checked_on"] = "2020-01-01"
    state_path.write_text(json.dumps(state))
    calls.clear()
    aged = twpub._download_gcis_catalog(spec, _args(), tmp_path)
    assert aged.status == "up_to_date"
    assert calls == [twpub.GCIS_CATALOG_URL]

    state = json.loads(state_path.read_text())
    state["datasets"][dataset_ids[0]]["complete"] = False
    state_path.write_text(json.dumps(state))
    calls.clear()
    resumed = twpub._download_gcis_catalog(spec, _args(), tmp_path)
    assert resumed.status == "up_to_date"
    assert calls == [
        twpub.GCIS_CATALOG_URL,
        twpub.GCIS_DETAIL_URL.format(oid=dataset_ids[0]),
    ]

    state = json.loads(state_path.read_text())
    state["datasets"][dataset_ids[0]]["update_marker"] = "2026/09/01"
    state_path.write_text(json.dumps(state))
    version[0] = b"month,value\n201001,2\n"
    third = twpub._download_gcis_catalog(spec, _args(), tmp_path)
    assert third.status == "ok" and third.fetched_dates == 1
    assert {p.read_bytes() for p in (tmp_path / "raw" / spec.name).rglob("*.csv")} == {
        b"month,value\n201001,1\n", b"month,value\n201001,2\n",
    }


def test_fsc_catalog_rechecks_changed_row_counts_without_refetching_unchanged(
    tmp_path: Path, monkeypatch,
) -> None:
    dataset_ids = [str(UUID(int=i + 2001)) for i in range(50)]
    entries = [
        {"id": oid, "identifier": str(i), "name": f"表{i}",
         "row_count": 1 if i == 0 else 0}
        for i, oid in enumerate(dataset_ids)
    ]
    csv_body = [b"year,value\n2025,1\n"]
    calls: list[str] = []

    def get(url: str, _args: Namespace) -> Response:
        calls.append(url)
        if url == twpub.FSC_CATALOG_URL:
            return Response(b"[]", entries)
        if url == twpub.FSC_EXPORT_URL.format(identifier="0"):
            return Response(csv_body[0])
        raise AssertionError(url)

    monkeypatch.setattr(twpub, "_catalog_get", get)
    spec = next(s for s in twpub.ADDITIONAL_OFFICIAL_CATALOGS if s.kind == "fsc_catalog")
    first = twpub._download_fsc_catalog(spec, _args(), tmp_path)
    assert first.status == "ok" and first.fetched_dates == 1
    state_path = tmp_path / "state" / f"{spec.name}.json"
    prior_state = state_path.read_bytes()
    prior_inventory = _inventory_generation(tmp_path / f"{spec.name}.parquet")
    calls.clear()
    second = twpub._download_fsc_catalog(spec, _args(), tmp_path)
    assert second.status == "up_to_date"
    assert calls == [twpub.FSC_CATALOG_URL]
    assert state_path.read_bytes() == prior_state
    assert _inventory_generation(tmp_path / f"{spec.name}.parquet") == prior_inventory

    entries[0]["row_count"] = 2
    csv_body[0] = b"year,value\n2025,1\n2026,2\n"
    third = twpub._download_fsc_catalog(spec, _args(), tmp_path)
    assert third.status == "ok" and third.fetched_dates == 1
    assert len(list((tmp_path / "raw" / spec.name).rglob("*.csv"))) == 2
    state = json.loads((tmp_path / "state" / f"{spec.name}.json").read_text())
    assert state["datasets"][dataset_ids[0]]["row_count"] == 2


def test_extended_catalogs_do_not_change_opening_source_contract() -> None:
    assert "gcis_open_data_catalog" not in twpub.DEFAULT_DATASETS
    assert "fsc_open_data_catalog" not in twpub.DEFAULT_DATASETS
    research = twpub._select_specs(["research_platform"])
    assert len(research) == len(twpub.RESEARCH_PLATFORM_DATASETS) > 0
    assert not ({s.name for s in research} & twpub.DEFAULT_DATASETS.keys())
    assert len({s.url for s in research}) == len(research)
    reports = twpub._select_specs(["official_research_report"])
    assert reports == list(twpub.OFFICIAL_RESEARCH_REPORTS)
    assert not ({s.name for s in reports} & {s.name for s in research})
    etf_sources = twpub._select_specs(["official_etf_filing_index", "official_etf_filing_holdings", "official_etf_issuer_holdings"])
    assert len(etf_sources) == len(twpub.OFFICIAL_ETF_FILING_INDEXES) + 2
    assert not ({s.name for s in reports + etf_sources} & twpub.DEFAULT_DATASETS.keys())
    assert len(twpub._select_specs(["all-extended"])) == len(twpub.DEFAULT_DATASETS) + 2 + len(research) + len(reports) + len(etf_sources)
    assert {s.kind for s in twpub._select_specs(["gcis", "fsc"])} == {
        "gcis_catalog", "fsc_catalog",
    }


def test_recurring_rank_keeps_etf_codes_and_distinguishes_households_from_shares():
    from datetime import date
    import pytest
    payload = {"stat": "OK", "title": "109年10月 定期定額交易戶數統計排行月報表",
               "groups": [{"start": 0, "span": 1, "title": ""}, {"start": 1, "span": 3, "title": "股票"},
                          {"start": 4, "span": 3, "title": "ETF"}],
               "fields": [" ", "代號", "名稱", "交易戶數", "代號", "名稱", "交易戶數"],
               "data": [["1", "2330", "台積電", "1,234", "0050", "元大台灣50", "2,000"]]}
    rows = twpub._recurring_rank_frame(payload, date(2020, 10, 1)).to_dicts()
    assert [(r["instrument_type"], r["symbol"], r["trading_accounts"]) for r in rows] == [
        ("stock", "2330", 1234), ("etf", "0050", 2000)]
    with pytest.raises(twpub.HistoricalResponseError):
        twpub._recurring_rank_frame(payload, date(2020, 11, 1))


def test_same_day_reuse_requires_the_actual_source_response(tmp_path, monkeypatch):
    spec = twpub.RESEARCH_PLATFORM_DATASETS[0]
    monkeypatch.setattr(twpub, "RESEARCH_PLATFORM_DATASETS", (spec,))
    monkeypatch.setattr(twpub, "_snapshot_as_of_date", lambda: "2026-11-26")
    metadata = tmp_path / "receipts"
    metadata.mkdir()
    raw = tmp_path / "raw" / spec.name / "empty.json"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"[\n]\n")
    twpub._write_json(metadata / "download_summary.json", {
        "output_dir": str(tmp_path), "generated_at_utc": "2026-11-25T17:00:00Z", "failed_count": 0,
    })
    twpub._write_json(metadata / "dataset_manifest.json", [{"name": spec.name, "url": spec.url}])
    result = twpub.DownloadResult(spec.name, "empty", 0, None, raw_path=str(raw))
    twpub._write_csv_report(metadata / "download_report.csv", [result])
    archive = twpub.archive_research_report(metadata, tmp_path, "2026-11-25T17:00:00Z")
    assert archive.parent.name == "2026-11-26"
    assert archive == twpub.archive_research_report(metadata, tmp_path, "2026-11-25T17:00:00Z")
    assert archive.read_bytes() == (metadata / "download_report.csv").read_bytes()
    assert twpub.research_batch_current(metadata, tmp_path)
    raw.write_bytes(b'{"error":"unavailable"}')
    assert not twpub.research_batch_current(metadata, tmp_path)
    raw.write_bytes(b"[]")
    monkeypatch.setattr(twpub, "_snapshot_as_of_date", lambda: "2026-11-27")
    assert not twpub.research_batch_current(metadata, tmp_path)


def test_research_source_rejects_error_array_without_recording_it_as_empty(tmp_path, monkeypatch):
    import pytest
    spec = twpub.RESEARCH_PLATFORM_DATASETS[0]
    args = _args()
    args.skip_raw = False
    response = Response(b'["upstream unavailable"]')
    response.headers = {"content-type": "application/json"}
    monkeypatch.setattr(twpub, "_http_get", lambda *args, **kwargs: response)
    with pytest.raises(twpub.HistoricalResponseError):
        twpub._download_snapshot_url(spec, args, tmp_path)
    assert [p.read_bytes() for p in (tmp_path / "raw" / spec.name).glob("*.json")] == [response.content]


def test_research_policy_accepts_current_values_with_labeled_time_basis() -> None:
    assert research_acceptance("twpub_cbc_m1b_raw", 100, "bulk_no_original_values") == (
        "current_revised_version", "official_announcement_else_inferred", "yes_after_date_mapping",
    )
    assert research_acceptance("twpub_tdcc_retail_holder_ratio", 10, "snapshot_no_old_vintage") == (
        "current_captured_version", "first_observed_at_only", "yes_from_first_observation",
    )
    assert research_acceptance("x", 0, "all_null") == ("unavailable", "unavailable", "no")


def test_official_violation_exports_retain_sign_venue_and_source_row_order():
    raw = ('108/01/31-108/01/31\n'
           '申報日期,類別,買進、賣出合計總金額,買進、賣出相抵後金額\n'
           '108/01/31,上櫃,100,-80\n108/01/31,興櫃,100,70\n108/01/31,興櫃,80,-60\n'
           '申報日期,證券名稱,證券代號,證券商名稱,個股違約總金額(註1)\n'
           '108/01/31,基金,"=""00637L""",經紀商,200\n').encode('cp950')
    start = date(2019, 1, 31)
    rows = official.settlement_defaults(raw, 'tpex', start, start)
    assert [(row['market'], row['net_twd'], row['source_market_position']) for row in rows[:3]] == [
        ('tpex', -80, 1), ('emerging', 70, 1), ('emerging', -60, 2),
    ]
    assert rows[-1]['symbol'] == '00637L'
    with pytest.raises(ValueError, match='does not echo'):
        official.settlement_defaults(raw, 'tpex', date(2019, 1, 30), start)


def test_official_tpex_recurring_export_proves_row_count_and_grain():
    raw = ('定期定額交易戶數統計排行月報表\n資料日期:111/11\n'
           '排行,股票代號,股票名稱,股票交易戶數,ETF代號,ETF名稱,ETF交易戶數\n'
           '1,6488,股票A,20,00679B,ETF B,30\n2,,,,00697B,ETF C,4\n共2筆\n').encode('utf-8-sig')
    day = date(2022, 11, 1)
    assert [(r['rank'], r['symbol'], r['trading_accounts']) for r in official.tpex_recurring_rank(raw, day)] == [
        (1, '6488', 20), (1, '00679B', 30), (2, '00697B', 4),
    ]
    with pytest.raises(ValueError, match='truncated'):
        official.tpex_recurring_rank(raw.replace('共2筆'.encode(), '共3筆'.encode()), day)


@pytest.mark.parametrize("closed,complete,refresh,skip", [
    ((True, True), True, False, True),
    ((True, False), True, False, False),
    ((False, True), True, False, False),
    ((True, True), False, False, False),
    ((True, True), True, True, False),
])
def test_default_incremental_skips_only_verified_closed_window(tmp_path, monkeypatch, closed, complete, refresh, skip):
    from stockagent.live import market_status
    spec = twpub.OFFICIAL_RESEARCH_REPORTS[0]
    args = _args()
    args.refresh = refresh
    prior = {"checked_through": "2026-12-11", "coverage_complete": complete}
    monkeypatch.setattr(twpub, "_report_state", lambda path: dict(prior))
    monkeypatch.setattr(twpub, "_read_existing_row_count", lambda path: 123)
    monkeypatch.setattr(twpub, "_historical_bounds", lambda *_: (date(2026, 12, 12), date(2026, 12, 13)))
    monkeypatch.setattr(twpub, "_snapshot_as_of_date", lambda: "2026-12-14")
    monkeypatch.setattr(market_status, "tw_stock_clearing_day_closed", lambda day, **_: closed[day.day-12])
    def source(*args, **kwargs):
        raise RuntimeError("probe required")
    monkeypatch.setattr(twpub, "_fetch_official_report", source)
    if skip:
        result = twpub._download_settlement_defaults(spec, args, tmp_path)
        assert result.status == "up_to_date" and result.rows == 123 and result.skipped_dates == 2
        assert not list(tmp_path.iterdir())
    else:
        with pytest.raises(RuntimeError, match="probe required"):
            twpub._download_settlement_defaults(spec, args, tmp_path)


def test_official_report_recovers_uncommitted_source_bytes_without_calling_provider(tmp_path, monkeypatch):
    spec = twpub.OFFICIAL_RESEARCH_REPORTS[0]
    raw = b'known source export'
    unit = '2025-03-31'
    digest = hashlib.sha256(raw).hexdigest()
    location = tmp_path / 'raw' / spec.name / f'{unit}.{digest[:24]}.csv'
    location.parent.mkdir(parents=True)
    location.write_bytes(raw)
    monkeypatch.setattr(twpub, '_http_get', lambda *_args, **_kwargs: pytest.fail('provider must not be called'))
    records, observed_at, _, sha, path = twpub._fetch_official_report(spec, _args(), tmp_path, unit,
                                                                     lambda body: [{'body': body}])
    assert (records, sha, path) == ([{'body': raw}], digest, str(location))
    proof = {'raw_path': path, 'rows': 3, 'observed_at_utc': observed_at}
    assert twpub._report_period_can_reuse(tmp_path, spec, proof, 3, False)
    assert not twpub._report_period_can_reuse(tmp_path, spec, proof, 2, False)


def test_filing_index_distinguishes_source_empty_and_throttle():
    day = date(2025, 3, 31)
    assert official.mops_etf_filing_index('<body>櫃買基金每季投資資產及比率明細表 查無資料</body>'.encode(), day, 'tpex') == []
    assert official.mops_etf_filing_index('<body>民國 114 年 01 季 基金每季持股明細表 查無資料</body>'.encode(), day, 'twse') == []
    with pytest.raises(ValueError, match='source-empty notice'):
        official.mops_etf_filing_index(b'<body>Overrun - Too many query requests</body>', day, 'tpex')
    raw = ('''<table class="hasBorder"><tr><th>公司名稱</th><th>基金名稱</th><th>電子檔案</th></tr>
      <tr><td>新光投信</td><td>電動車 ETF</td><td><a href="/nas/t78fun/2025/A00014_05_06_00925_202501.pdf">報表</a></td></tr>
      </table>''').encode()
    assert official.mops_etf_filing_index(raw, day, 'twse')[0]['fund_symbol'] == '00925'
    with pytest.raises(ValueError, match='identity mismatch'):
        official.mops_etf_filing_index(raw, date(2025, 6, 30), 'twse')


def test_pdf_counter_reuses_one_portfolio_when_primary_link_appears(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import polars as pl

    spec = twpub.OFFICIAL_ETF_FILING_HOLDINGS
    index = twpub.OFFICIAL_ETF_FILING_INDEXES[0]
    counter = '/nas/t78fun/2020/A00037_05_06_00668K_202001.pdf'
    primary = counter.replace('00668K', '00668')
    date_label = '2020-03-31'
    observed = '2020-04-15T06:00:00+00:00'
    item = dict(date=date_label, market='twse', manager_code='A00037', manager_name='國泰投信',
                fund_symbol='00668K', fund_name='國泰基金加掛', filing_path=counter, _downloaded_at_utc=observed)
    index_path = tmp_path / f'{index.name}.parquet'
    pl.DataFrame([item]).write_parquet(index_path)
    content = b'%PDF-retained'
    digest = hashlib.sha256(content).hexdigest()
    stem = hashlib.sha256(counter.encode()).hexdigest()[:16]
    relative = f'{date_label}/00668K.{stem}.{digest}.pdf'
    archived = tmp_path / 'raw' / spec.name / relative
    archived.parent.mkdir(parents=True)
    archived.write_bytes(content)
    state_path = tmp_path / 'state' / f'{spec.name}.json'
    twpub._write_json(state_path, {'filings': {counter: {'state': 'parse_pending', 'parse_version': 16,
        'raw_file': relative, 'observed_at_utc': observed, 'sha256': digest}}})
    monkeypatch.setattr(twpub, 'ProcessPoolExecutor', lambda max_workers, **_: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(twpub, '_validated_taiex_session_dates', lambda *_: ({date(2020, 3, 31)}, None))
    monkeypatch.setattr(twpub, '_http_get', lambda *_a, **_kw: pytest.fail('Retained source must not be downloaded again'))

    def parse(body, filing, *, last_session):
        assert body == content and filing['fund_symbol'] == '00668'
        assert filing['source_counter_symbol'] == '00668K' and last_session == date_label
        return [{**filing, 'asset_name': 'one holding', 'holding_row': 1}]

    monkeypatch.setattr(official, 'mops_etf_pdf_holdings', parse)
    args = _args()
    args.start_date = args.end_date = date_label
    args.skip_raw, args.max_dates, args.date_workers = False, 5, 1
    twpub._download_etf_pdf_holdings(spec, args, tmp_path)
    counter_receipt = json.loads(state_path.read_bytes())['filings'][counter]
    assert counter_receipt['portfolio_primary_symbol'] == '00668'
    assert counter_receipt['state'] == 'published'

    pl.DataFrame([item, {**item, 'fund_symbol': '00668', 'fund_name': '國泰基金',
                        'filing_path': primary}]).write_parquet(index_path)
    twpub._download_etf_pdf_holdings(spec, args, tmp_path)
    proof = json.loads(state_path.read_bytes())['filings'][primary]
    assert proof['state'] == 'shared_fund' and proof['portfolio_resource'] == counter
    assert proof['portfolio_sha256'] == digest
    with ParquetSource(tmp_path / f'{spec.name}.parquet') as source:
        assert source.scan().select('fund_symbol', 'source_counter_symbol', '_resource').collect().rows() == [
            ('00668', '00668K', counter)]


def test_pdf_rejects_mislinked_fund_and_preserves_asset_and_currency_units(monkeypatch):
    import fitz

    cells = [['債券名稱', '持債量（面額）', '市值（計價幣千元）', '市值佔淨資產價值比率(%)'],
             ['Treasury', '1,000', '30', '1.23'], ['合計', '1,000', '30', '1.23']]
    page = SimpleNamespace(number=0, get_text=lambda: '民國115年3季 代號 00679B 申報日期：115/10/05',
        find_tables=lambda: SimpleNamespace(tables=[SimpleNamespace(extract=lambda: cells)]))

    class Document(list):
        is_encrypted = is_repaired = False
        page_count = 1

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    monkeypatch.setattr(fitz, 'open', lambda **_: Document([page]))
    context = {'fund_symbol': '00679B', 'date': '2026-09-30'}
    records = official.mops_etf_pdf_holdings(b'%PDF-example', context)
    assert [(r['asset_type'], r['quantity_unit'], r['source_report_date']) for r in records] == [
        ('bond', 'face_value_as_reported', '2026-10-05'),
    ]
    assert records[0]['market_value_twd_thousands'] is None
    assert records[0]['market_value_fund_currency_thousands'] == Decimal(30)
    with pytest.raises(ValueError, match='fund or period'):
        official.mops_etf_pdf_holdings(b'%PDF-example', {**context, 'fund_symbol': '00843B'})


def test_fund_inception_correction_persists_even_with_zero_pdf_work(tmp_path, monkeypatch):
    import polars as pl

    index, spec = twpub.OFFICIAL_ETF_FILING_INDEXES[0], twpub.OFFICIAL_ETF_FILING_HOLDINGS
    key = "/nas/t78fun/2015/A00005_06_06_00708L_201504.pdf"
    item = {"date": "2015-12-31", "market": "twse", "manager_code": "A00005", "manager_name": "元大投信",
            "fund_symbol": "00708L", "fund_name": "元大黃金正二", "filing_path": key,
            "_downloaded_at_utc": "2026-11-30T18:00:00+00:00"}
    pl.DataFrame([item]).write_parquet(tmp_path / f"{index.name}.parquet")
    state = tmp_path / "state" / f"{spec.name}.json"
    twpub._write_json(state, {"filings": {key: {"state": "parse_pending", "error": "mislinked"}}})
    twpub._write_json(state.with_suffix(".progress.json"), {"published": 0, "outside_fund_life": 0})
    monkeypatch.setattr(twpub, "_http_get", lambda *a, **kw: pytest.fail("pre-inception PDF queried"))
    args = _args()
    args.start_date = args.end_date = item["date"]
    args.skip_raw, args.max_dates, args.date_workers = False, 1, 1
    twpub._download_etf_pdf_holdings(spec, args, tmp_path)
    receipt = json.loads(state.read_bytes())["filings"][key]
    assert receipt["state"] == "outside_fund_life" and receipt["fund_inception_date"] == "2017-08-23"
    assert json.loads(state.with_suffix(".progress.json").read_bytes())["outside_fund_life"] == 1


def test_same_url_official_correction_keeps_old_pdf_and_fetches_new_body_once(tmp_path, monkeypatch):
    import polars as pl
    from concurrent.futures import ThreadPoolExecutor

    index, spec = twpub.OFFICIAL_ETF_FILING_INDEXES[0], twpub.OFFICIAL_ETF_FILING_HOLDINGS
    key, day = "/nas/t78fun/2020/A00011_05_06_00601_202001.pdf", "2020-03-31"
    item = {"date": day, "market": "twse", "manager_code": "A00011", "manager_name": "投信",
            "fund_symbol": "00601", "fund_name": "基金", "filing_path": key, "_downloaded_at_utc": "2025-01-01T00:00:00Z"}
    pl.DataFrame([item]).write_parquet(tmp_path / f"{index.name}.parquet")
    old, new = b"%PDF-previous", b"%PDF-corrected"
    old_sha = hashlib.sha256(old).hexdigest()
    rel = f"{day}/00601.{hashlib.sha256(key.encode()).hexdigest()[:16]}.{old_sha}.pdf"
    raw = tmp_path / "raw" / spec.name / rel
    raw.parent.mkdir(parents=True)
    raw.write_bytes(old)
    state = tmp_path / "state" / f"{spec.name}.json"
    twpub._write_json(state, {"filings": {key: {"state": "parse_pending", "parse_version": 30,
        "sha256": old_sha, "observed_at_utc": "2025-01-02T00:00:00Z", "raw_file": rel}}})
    monkeypatch.setattr(twpub, "ProcessPoolExecutor", lambda max_workers, **_: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(twpub, "_mops_pdf_revision", lambda *_: {"changed": True, "etag": "new"})
    calls = []
    def get(url, **_):
        calls.append(url)
        return SimpleNamespace(content=new, url=url)
    def parse(blob, filing, **_):
        assert blob == new
        return [{**filing, "asset_name": "correct fund", "holding_row": 1}]
    monkeypatch.setattr(twpub, "_http_get", get)
    monkeypatch.setattr(official, "mops_etf_pdf_holdings", parse)
    args = _args()
    args.start_date = args.end_date = day
    args.skip_raw, args.max_dates, args.date_workers = False, 5, 1
    for _ in range(2):
        twpub._download_etf_pdf_holdings(spec, args, tmp_path)
    result = json.loads(state.read_bytes())["filings"][key]
    assert calls == [spec.url + key] and raw.read_bytes() == old
    assert result["state"] == "published" and result["superseded_original"]["sha256"] == old_sha
    assert (tmp_path / "raw" / spec.name / result["raw_file"]).read_bytes() == new


@pytest.mark.parametrize("parse_error", [True, False])
def test_corrected_primary_reconciles_existing_partial_rows_and_keeps_both_originals(tmp_path, monkeypatch, parse_error):
    from concurrent.futures import ThreadPoolExecutor
    import polars as pl

    index, spec = twpub.OFFICIAL_ETF_FILING_INDEXES[0], twpub.OFFICIAL_ETF_FILING_HOLDINGS
    day, key = "2020-03-31", "/nas/t78fun/2020/A00011_05_06_00601_202001.pdf"
    clock = "2025-01-02T00:00:00+00:00"
    item = {"date": day, "market": "twse", "manager_code": "A00011", "manager_name": "投信", "fund_symbol": "00601",
            "fund_name": "基金", "filing_path": key, "_downloaded_at_utc": clock}
    pl.DataFrame([item]).write_parquet(tmp_path / f"{index.name}.parquet")
    originals = {}
    for name in ("indexed", "alternative"):
        data = ("%PDF-" + name).encode()
        path = Path(day) / (name + ".pdf")
        target = tmp_path / "raw" / spec.name / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        originals[name] = {"raw_file": str(path), "sha256": hashlib.sha256(data).hexdigest(), "observed_at_utc": clock}
    row = {**item, "asset_name": "earlier disclosure", "holding_row": 1}
    path = tmp_path / f"{spec.name}.parquet"
    saved = twpub._official_report_frame(spec, [row], key, clock, "https://example.org/alternative", originals["alternative"]["sha256"])
    pl.concat([saved, saved.with_columns(pl.lit("other filing").alias("_resource"))]).write_parquet(path)
    state = tmp_path / "state" / f"{spec.name}.json"
    twpub._write_json(state, {"filings": {key: {**originals["alternative"], "state": "verified_partial", "rows": 1,
        "parse_version": 32, "alternate_source_url": "https://example.org/alternative", "indexed_original": originals["indexed"],
        "source_revision_pending": True}}})
    updated = b"%PDF-current primary"
    monkeypatch.setattr(twpub, "ProcessPoolExecutor", lambda max_workers, **_: ThreadPoolExecutor(max_workers))
    monkeypatch.setattr(twpub, "_http_get", lambda url, **_: SimpleNamespace(content=updated, url=url))
    def parse(blob, *_args, **_kwargs):
        assert blob == updated
        if parse_error:
            raise ValueError("official replacement contains a different fund")
        return []
    monkeypatch.setattr(official, "mops_etf_pdf_holdings", parse)
    args = _args()
    args.start_date = args.end_date = day
    args.skip_raw, args.max_dates, args.date_workers = False, 5, 1
    twpub._download_etf_pdf_holdings(spec, args, tmp_path)
    rec = json.loads(state.read_bytes())["filings"][key]
    rows = twpub.collect_parquet(path, lambda t: t.select("_resource")).get_column("_resource").to_list()
    assert "other filing" in rows
    if parse_error:
        assert key in rows and rec["state"] == "verified_partial" and rec["rows"] == 1
        assert rec["sha256"] == originals["alternative"]["sha256"] and rec["superseded_indexed_original"] == originals["indexed"]
        assert rec["indexed_original"]["sha256"] == hashlib.sha256(updated).hexdigest()
    else:
        assert key not in rows and rec["state"] == "source_empty" and rec["rows"] == 0
        assert rec["superseded_original"] == originals["indexed"]
        assert rec["superseded_alternative"]["sha256"] == originals["alternative"]["sha256"]


def test_yuanta_keeps_inception_and_historically_quoted_funds_outside_current_registry(tmp_path, monkeypatch):
    import polars as pl
    from stockagent.data import tw_current_trading_universe as universe

    registry = tmp_path / "universe.json"
    registry.write_text('{"fingerprint":"abc"}')
    monkeypatch.setattr(universe, "receipt_path", lambda *_: registry)
    monkeypatch.setattr(universe, "load_recorded_universe", lambda *_a, **_k: {"records": [
        {"market": "twse", "symbol": "00660", "security_type": "etf", "name": "元大歐洲50", "listing_date": "2016-07-15"}
    ]})
    pl.DataFrame({"基金代號": ["00660", "00667"], "基金中文名稱": ["元大歐洲50", "元大韓國"],
                  "基金類型": ["指數股票型基金"] * 2, "成立日期": ["1050601", "1050930"],
                  "上市日期": ["1050615", "1051007"]}).write_parquet(tmp_path / "twse_etf_fund_basic.parquet")
    pl.DataFrame({"證券代號": ["00667"] * 2, "date": ["2016-10-07", "2018-12-18"]}).write_parquet(
        tmp_path / "twse_daily_ohlcv.parquet")
    windows, missing = twpub._yuanta_portfolio_windows(tmp_path, [date(2026, 12, 1)])
    assert not missing and windows == {"00660": (date(2016, 6, 1), None),
                                      "00667": (date(2016, 9, 30), date(2018, 12, 18))}


def test_monthly_top_five_keeps_unknown_quantities_and_rejects_wrong_period():
    listing = [["民國114年12月", "公司代號/名稱: A0001，兆豐投信", "", "申報日期:2026/01/09"],
               ["基金名稱", "名次", "股票名稱", "基金佔淨資產價值之比例(%)"],
               *[["", str(i), f"stock {i}", str(6-i)] for i in range(1, 6)], ["合計", "", "15", ""]]
    page = SimpleNamespace(get_text=lambda: "名次 (代號:00982T) 合計",
                           find_tables=lambda: SimpleNamespace(tables=[SimpleNamespace(extract=lambda: listing)]))
    class Document(list):
        page_count = 1
    filing = {"fund_symbol": "00982T", "manager_code": "A00001", "date": "2025-12-31"}
    rows = official._ranked_top_five(Document([page]), filing)
    assert [row["holding_rank"] for row in rows] == [1, 2, 3, 4, 5]
    assert all(row["source_coverage"] == "reported_top_five_only" and row["quantity"] is None for row in rows)
    assert official._ranked_top_five(Document([page]), {**filing, "date": "2024-12-31"}) is None
    listing[-1][2] = "17"
    with pytest.raises(ValueError, match="subtotal"):
        official._ranked_top_five(Document([page]), filing)


def test_yuanta_pdf_audit_copies_match_each_original_holding_without_recounting(monkeypatch):
    import fitz

    header = ['股票名稱', '持股比率(%)', '市值(新台幣千元)', '持股量(股)']
    evidence = ['元大證券投資信託股份有限公司', '基金(代號 00642U)', '申報日期:109/10/14',
                *header, *header, '季別:109年第3季', '比對', '檢核比對符合']
    row = ['現金', '20', '-', '500', '現金', '500', '20', '-']
    totals = ['合計', '20', '0', '500', '500', '0', '20']
    cells = [['資產名稱', '持有數量(股/口)', '市值(新台幣千元)', '佔淨資產價值比率(%)'],
             ['現金', '-', '500', '20']]
    first = SimpleNamespace(number=0, get_text=lambda: '元大 代號00642U 季別:109年第3季 申報日期:109/10/14',
        find_tables=lambda: SimpleNamespace(tables=[SimpleNamespace(extract=lambda: cells)]))
    second = SimpleNamespace(number=1, get_text=lambda: '\n'.join([*evidence, *row, *totals]))

    class Document(list):
        is_encrypted = is_repaired = False
        page_count = 2

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    monkeypatch.setattr(fitz, 'open', lambda **_: Document([first, second]))
    filing = {'manager_code': 'A00005', 'fund_symbol': '00642U', 'date': '2020-09-30'}
    holdings = official.mops_etf_pdf_holdings(b'%PDF-example', filing)
    assert [(r['asset_name'], r['market_value_twd_thousands']) for r in holdings] == [('現金', Decimal(500))]
    row[3] = row[5] = '600'
    with pytest.raises(ValueError, match='does not cover the complete original holdings'):
        official.mops_etf_pdf_holdings(b'%PDF-example', filing)


def test_yuanta_uses_actual_holdings_and_matches_source_announcement_day():
    payload = {'PCF': {'markcd': '0050', 'fundid': '123', 'trandate': '20240110', 'anndate': '20240111'},
               'InKind': {'StockWeights': [{'code': 'ignore'}]}, 'Cash': None, 'Memo': None,
               'FundWeights': {'Summary': {'code': '123'}, 'StockWeights': [
                   {'code': '2330', 'name': '台積電', 'weights': 46.76, 'qty': 239247336},
               ]}}
    raw = json.dumps(payload).encode()
    records = official.yuanta_etf_holdings(raw, '0050', date(2024, 1, 11))
    assert [(r['date'], r['source_announcement_date'], r['asset_symbol'], r['quantity_unit']) for r in records] == [
        ('2024-01-10', '2024-01-11', '2330', 'shares'),
    ]
    assert records[0]['holding_weight_pct'] == Decimal('46.76')
    with pytest.raises(ValueError, match='identity'):
        official.yuanta_etf_holdings(raw, '0050', date(2024, 1, 10))


def test_pdf_continuation_requires_the_same_column_boundaries(monkeypatch):
    import fitz

    def page(number, values, x_offset):
        columns = [(p + x_offset, 0, p + x_offset + 10, 20) for p in (10, 20, 30, 40)]
        table = SimpleNamespace(extract=lambda: values, rows=[SimpleNamespace(cells=columns)])
        return SimpleNamespace(number=number, find_tables=lambda: SimpleNamespace(tables=[table]),
                               get_text=lambda: '民國115年第3季 代號:00679B 申報日期 115/10/05')

    class Document(list):
        is_encrypted = is_repaired = False
        page_count = 2

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    first = page(0, [['債券名稱', '持有面額', '市值(新台幣千元)', '持債比率(%)'], ['A', '100', '20', '0.5']], 0)
    next_table = [['B', '200', '40', '1.0']]
    context = {'fund_symbol': '00679B', 'date': '2026-09-30'}
    monkeypatch.setattr(fitz, 'open', lambda **_: Document([first, page(1, next_table, 0.3)]))
    assert [r['asset_name'] for r in official.mops_etf_pdf_holdings(b'%PDF-example', context)] == ['A', 'B']
    monkeypatch.setattr(fitz, 'open', lambda **_: Document([first, page(1, next_table, 5)]))
    with pytest.raises(ValueError, match='page 2'):
        official.mops_etf_pdf_holdings(b'%PDF-example', context)
