from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import stat
from types import SimpleNamespace

import numpy as np
import pytest

from stockagent.data import tw_current_trading_universe as universe
from stockagent.live import opening_price_acquisition as acquisition
from stockagent.live import quote_provider as quotes, signal_engine as signals


DAY = "2026-10-13"


def fund_notice_spec(symbol="0050", start=DAY, resume="2026-10-16"):
    return {"symbol": symbol, "suspension_date": start, "resume_date": resume,
        "url": f"https://www.twse.com.tw/zh/ETFortune/announcement?company=A00010&date=20261010&fund={symbol}&seq=1&type=all"}


def fund_notice_body(symbol="0050"):
    return (f"<html><body>（證券代號{symbol}，以下簡稱本基金）"
        "受益憑證停止交易期間：115年10月13日至115年10月15日"
        "新受益憑證上市買賣日：115年10月16日</body></html>").encode()


def configure_fund_notice(setup, monkeypatch):
    spec = fund_notice_spec()
    path = setup.root.parent / "fund_notices.json"
    path.write_text(json.dumps({"contract": universe.FUND_SUSPENSION_CONTRACT, "notices": [spec]}))
    monkeypatch.setattr(universe, "FUND_SUSPENSION_CONFIG", path)
    setup.by_url[spec["url"]] = fund_notice_body()
    return spec


def registry(market, stocks, etfs=()):
    venue = "上市" if market == "listed" else "上櫃"
    rows = ["<tr><td>有價證券代號及名稱</td></tr>"]
    for section, records in (("股票", stocks), ("ETF", etfs)):
        rows.append(f"<tr><td>{section}</td></tr>")
        for code, name, listed in records:
            cells = [f"{code}　{name}", "TW0000000000", listed, venue, "電子", "ESVUFR", ""]
            rows.append("<tr>" + "".join(f"<td>{v}</td>" for v in cells) + "</tr>")
    return ("<html><body><table>" + "".join(rows) + "</table></body></html>").encode("cp950")


def twse_catalog_content(symbols=("0050",)):
    return json.dumps({"stat": "OK", "fields": ["上市日期", "證券代號", "證券簡稱", "發行人", "標的指數"],
        "data": [["2003.06.30", symbol, "測試ETF", "投信", "指數"] for symbol in symbols]}, ensure_ascii=False).encode()


@pytest.fixture
def setup(monkeypatch, tmp_path):
    clock = [datetime.fromisoformat(DAY + "T08:30:00+08:00")]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0].astimezone(tz or universe.TAIPEI)

    for module in (universe, quotes, acquisition, signals):
        monkeypatch.setattr(module, "datetime", Clock)
    monkeypatch.setenv("STOCKAGENT_TW_TRADING_UNIVERSE_ROOT", str(tmp_path / "universe"))
    monkeypatch.setenv("STOCKAGENT_TW_OPENING_SNAPSHOT_ROOT", str(tmp_path / "opens"))
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_CACHE_KEY", None)
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_CACHE", {})
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_REQUESTED", set())
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_DIRTY", False)
    universe._read_receipt.cache_clear()
    quotes._opening_receipt_scope_fingerprint.cache_clear()
    raw = {
        "twse_registry": registry("listed", [("2330", "台積電", "1994/09/05"), ("2303", "聯電", "1985/07/16")], [("0050", "元大台灣５０", "2003/06/30")]),
        "tpex_registry": registry("otc", [("6488", "環球晶", "2011/10/18"), ("5285", "界霖", "2010/06/01")]),
        "twse_halts": json.dumps([{"Code": "2303", "TradingHaltDate": "20261013", "TradingResumptionDate": "", "TradingHaltTime": "090000"}]).encode(),
        "tpex_status": json.dumps([{"Date": "1151013", "SecuritiesCompanyCode": "5285", "SuspensionOfTrading": "Y"}]).encode(),
        "tpex_halts": b"[]",
        "twse_suspensions": json.dumps({"stat": "ok", "tables": [{"title": "115年10月13日 停止買賣", "fields": ["證券代號", "停止買賣開始日期"], "data": []}]}).encode(),
        "twse_etf_catalog": twse_catalog_content(),
        **{"tpex_etf_" + name: catalog_content(()) for name in universe.TPEX_ETF_CATALOGS},
    }
    by_url = {universe.SOURCES[name]: value for name, value in raw.items()}
    root = tmp_path / "source" / "stocks"
    root.mkdir(parents=True)
    (root.parent / "twse_daily_ohlcv.parquet").touch()
    monkeypatch.setenv("STOCKAGENT_TW_REFERENCE_ROOT", str(root))
    import polars as pl
    reference = root.parent / "tw_share_replacement_reference.parquet"
    pl.DataFrame(schema={"symbol": pl.String, "suspension_date": pl.Date,
                         "resume_date": pl.Date, "historical_halt_evidence": pl.Boolean}).write_parquet(reference)
    manifest = root.parent / "raw" / "manifest.jsonl"
    manifest.parent.mkdir()
    manifest.write_bytes(b'{}\n')
    def receipt(path):
        content = path.read_bytes()
        return {"size": len(content), "sha256": hashlib.sha256(content).hexdigest()}
    (root.parent / "tw_share_replacement_reference.summary.json").write_text(json.dumps({
        "generated_at_utc": "2026-10-13T00:00:00+00:00", "source_download_complete": True,
        "lifecycle_catalog_complete": True, "complete_all_markets": True,
        "coverage_end": DAY, "announced_resumption_query_end": "2026-11-13", "rows": 0,
        "output_receipt": receipt(reference),
        "raw_receipt_manifest": receipt(manifest) | {"relative_path": "raw/manifest.jsonl"}}))
    yield SimpleNamespace(clock=clock, raw=raw, by_url=by_url, root=root,
                          publish=lambda **kw: universe.refresh_current_universe(DAY, fetch=by_url.__getitem__, **kw))
    universe._read_receipt.cache_clear()
    quotes._opening_receipt_scope_fingerprint.cache_clear()


def test_official_membership_not_alive_mask_and_preopen_effective_halts(setup):
    receipt = setup.publish()
    assert (receipt["listed_count"], receipt["halted_count"], receipt["trading_count"]) == (5, 2, 3)
    assert receipt["observed_at_taipei"].startswith(DAY + "T08:30")
    assert receipt["evaluated_at_taipei"].startswith(DAY + "T09:00")
    assert receipt["historical_pit_claim"] is False
    panel = SimpleNamespace(symbols=["2303", "2330", "8888"], alive_mask=np.asarray([[True, False, True]]), close_prices=np.asarray([[50., 1000., 1.]]))
    request = signals._live_quote_request(config=SimpleNamespace(data=SimpleNamespace(parquet_root=str(setup.root))), panel=panel, panel_idx=0, execution_mode="tw_day_trade", observation="session_open", price_source="tw", prices_csv=None, yahoo_chunk_size=80, tw_latest_quote_cache_seconds=0, tw_latest_quote_force_refresh=False)
    np.testing.assert_array_equal(request["request_mask"], [False, True, False])
    assert request["symbols"] == panel.symbols  # Checkpoint/model shape unchanged.
    assert request["tw_trading_universe"]["symbols"] == ["0050", "2330", "6488"]
    assert request["tw_trading_universe"]["official_not_in_model_symbols"] == ["0050", "6488"]
    assert request["tw_trading_universe"]["model_official_trading_count"] == 1


def test_official_fund_suspension_keeps_listing_but_corrects_trading_denominator(setup, monkeypatch):
    configure_fund_notice(setup, monkeypatch)
    receipt = setup.publish(force=True)
    assert (receipt["listed_count"], receipt["halted_count"], receipt["trading_count"]) == (5, 3, 2)
    assert next(r for r in receipt["records"] if r["symbol"] == "0050")["trading_status"] == "halted"
    assert universe.FUND_SUSPENSION_SOURCE in receipt["sources"]
    assert universe.load_current_universe(DAY)["fingerprint"] == receipt["fingerprint"]


def test_new_fund_suspension_notice_invalidates_old_same_day_cached_membership(setup, monkeypatch):
    previous = setup.publish(force=True)
    configure_fund_notice(setup, monkeypatch)
    refreshed = setup.publish()  # A fresh prior head cannot hide a new notice.
    assert previous["trading_count"] == 3 and refreshed["trading_count"] == 2
    assert refreshed["fingerprint"] != previous["fingerprint"]
    assert universe.FUND_SUSPENSION_SOURCE in refreshed["sources"]


def test_official_fund_suspension_is_half_open_and_not_permanent(setup, monkeypatch):
    configure_fund_notice(setup, monkeypatch)
    assert universe.active_fund_suspension_notices("2026-10-12") == []
    assert len(universe.active_fund_suspension_notices(DAY)) == 1
    assert len(universe.active_fund_suspension_notices("2026-10-15")) == 1
    assert universe.active_fund_suspension_notices("2026-10-16") == []
    assert universe.active_fund_suspension_notices("2027-10-13") == []


@pytest.mark.parametrize("damage", ["symbol", "dates", "missing_label", "ambiguous"])
def test_official_fund_suspension_rejects_unconfirmed_body(damage):
    body = fund_notice_body()
    if damage == "symbol":
        body = fund_notice_body("0051")
    elif damage == "dates":
        body = body.replace("115年10月16日".encode(), "115年10月17日".encode())
    elif damage == "missing_label":
        body = body.replace("停止交易期間".encode(), "停止初級市場申贖期間".encode())
    else:
        body += body
    with pytest.raises(ValueError, match="official fund suspension"):
        universe.parse_fund_suspension_notice(body, fund_notice_spec())


def test_official_fund_suspension_failure_keeps_prior_pointer_and_successful_sources(setup, monkeypatch):
    accepted = setup.publish(force=True)
    spec = configure_fund_notice(setup, monkeypatch)
    setup.by_url[spec["url"]] = b"<html>unverified error page</html>"
    with pytest.raises(universe.TWTradingUniversePending):
        setup.publish(force=True)
    assert universe.load_current_universe(DAY)["fingerprint"] == accepted["fingerprint"]
    attempt = json.loads((universe.receipt_path(DAY).parent / "refresh_status.json").read_bytes())
    assert attempt["status"] == "invalid_source"
    assert attempt["sources"][universe._fund_notice_key(spec)]["status"] == "invalid_source"


def test_official_fund_suspension_raw_tampering_is_not_cached_as_valid(setup, monkeypatch):
    spec = configure_fund_notice(setup, monkeypatch)
    receipt = setup.publish(force=True)
    Path(receipt["sources"][universe._fund_notice_key(spec)]["raw_path"]).write_bytes(b"changed")
    universe._read_receipt.cache_clear()
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)


@pytest.mark.parametrize("url", [
    "http://www.twse.com.tw/zh/ETFortune/announcement?fund=0050",
    "https://www.twse.com.tw.evil.invalid/zh/ETFortune/announcement?fund=0050",
    "https://user@www.twse.com.tw/zh/ETFortune/announcement?fund=0050",
    "https://www.twse.com.tw:443/zh/ETFortune/announcement?fund=0050",
    "https://www.twse.com.tw/zh/ETFortune/announcement?company=A00010&date=20261010&fund=0051&seq=1&type=all",
])
def test_fund_suspension_descriptor_cannot_redirect_collector_to_unreviewed_source(url):
    with pytest.raises(ValueError):
        universe._validate_fund_notice_spec({**fund_notice_spec(), "url": url})


def test_fund_suspension_cannot_be_attached_without_correcting_status(setup, monkeypatch):
    configure_fund_notice(setup, monkeypatch)
    receipt = setup.publish(force=True)
    for row in receipt["records"]:
        if row["symbol"] == "0050":
            row["trading_status"] = "listed_for_regular_trading"
    receipt["halted_count"] -= 1
    receipt["trading_count"] += 1
    receipt["fingerprint"] = universe._identity(receipt)
    universe.receipt_path(DAY).write_text(json.dumps(receipt))
    universe._read_receipt.cache_clear()
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)


def test_registered_root_never_falls_back_to_model_history(setup):
    with pytest.raises(universe.TWTradingUniversePending):
        universe.opening_scope(["2330"], DAY)
    assert universe.official_scope_required(setup.root)
    assert not universe.official_scope_required(setup.root / "offline" / "stocks")


def test_registry_filters_instruments_future_listings_and_other_venue(setup):
    raw = registry("listed", [("2330", "台積電", "1994/09/05"), ("2881A", "特別股", "2020/01/01"), ("040001", "權證", "2020/01/01"), ("7866", "明日上市", "2026/10/14")], [("0050", "元大台灣５０", "2003/06/30")])
    assert [r["symbol"] for r in universe.parse_registry(raw, "listed", setup.clock[0])] == ["2330", "0050"]
    with pytest.raises(ValueError, match="empty"):
        universe.parse_registry(raw, "otc", setup.clock[0])
    with pytest.raises(ValueError, match="truncated"):
        universe.parse_registry(raw[:raw.rfind(b"</table>")], "listed", setup.clock[0])
    with pytest.raises(ValueError, match="header"):
        universe.parse_registry(b"<html><table><tr><td>error</td></tr></table></html>", "listed", setup.clock[0])
    assert len(universe.parse_registry(raw[:raw.rfind(b"</body>")], "listed", setup.clock[0])) == 2


@pytest.mark.parametrize("at,halted", [("08:59:59", False), ("09:00:00", True), ("09:19:59", True), ("09:20:00", False)])
def test_halt_interval_start_inclusive_end_exclusive(setup, at, halted):
    payloads = {"twse_halts": [{"Code": "2330", "TradingHaltDate": "20261013", "TradingHaltTime": "090000", "TradingResumptionDate": "20261013", "TradingResumptionTime": "092000"}], "tpex_halts": [], "tpex_status": [{"Date": "1151013", "SecuritiesCompanyCode": "6488", "SuspensionOfTrading": "N"}]}
    assert ("2330" in universe.halted_symbols(payloads, datetime.fromisoformat(DAY + "T" + at + "+08:00"))) is halted


def test_no_volume_is_not_a_membership_gate(setup):
    setup.publish()
    mask, scope = universe.opening_scope(["6488", "0050", "2330"], DAY)
    assert mask.all() and scope["official_trading_count"] == 3
    assert "volume" not in scope
    mask[:] = False
    scope["symbols"].clear()
    scope["official_not_in_model_symbols"].append("forged")
    next_mask, next_scope = universe.opening_scope(["6488", "0050", "2330"], DAY)
    assert next_mask.all() and len(next_scope["symbols"]) == 3
    assert "forged" not in next_scope["official_not_in_model_symbols"]


def test_tpex_separate_resume_rows_close_previous_halts_regardless_of_order(setup):
    payloads = {"twse_halts": [], "tpex_status": [{"Date": "1151012", "SecuritiesCompanyCode": "1788", "SuspensionOfTrading": ""}], "tpex_halts": [
        {"SecuritiesCompanyCode": "1788", "DateOfSuspendedTrading": "", "DateOfResumedTrading": "1150622", "TimeOfResumedTrading": "080000"},
        {"SecuritiesCompanyCode": "1788", "DateOfSuspendedTrading": "1150618", "DateOfResumedTrading": "", "TimeOfSuspendedTrading": "080000"},
    ]}
    assert "1788" not in universe.halted_symbols(payloads, setup.clock[0])
    payloads["tpex_halts"].append({"SecuritiesCompanyCode": "1788", "DateOfSuspendedTrading": "1151013", "DateOfResumedTrading": "", "TimeOfSuspendedTrading": "090000"})
    assert "1788" in universe.halted_symbols(payloads, setup.clock[0].replace(hour=9))


def test_explicit_today_resume_can_supersede_yesterdays_status(setup):
    payloads = {"twse_halts": [], "tpex_status": [{"Date": "1151012", "SecuritiesCompanyCode": "6488", "SuspensionOfTrading": "Ｙ"}], "tpex_halts": [{"SecuritiesCompanyCode": "6488", "DateOfSuspendedTrading": "", "DateOfResumedTrading": "1151013", "TimeOfResumedTrading": "090000"}]}
    assert "6488" in universe.halted_symbols(payloads, setup.clock[0])
    assert "6488" not in universe.halted_symbols(payloads, setup.clock[0].replace(hour=9))


def test_current_twse_financial_suspension_is_separate_from_temporary_halts(setup):
    payload = {"stat": "ok", "tables": [{"title": "115年10月13日 停止買賣", "fields": ["證券代號", "停止買賣開始日期"], "data": [["1589", "115年04月07日"]]}, {"notes": ["nonfinancial stops use issuer announcements"]}]}
    assert universe.current_twse_suspensions(payload, setup.clock[0]) == {"1589"}
    payload["stat"] = "invalid"
    with pytest.raises(ValueError, match="status"):
        universe.current_twse_suspensions(payload, setup.clock[0])


def test_canonical_corporate_suspension_is_receipt_verified_and_not_redownloaded(setup):
    import polars as pl
    reference = setup.root.parent / "tw_share_replacement_reference.parquet"
    pl.DataFrame({"symbol": ["2330"], "suspension_date": [setup.clock[0].date()],
                  "resume_date": [(setup.clock[0] + timedelta(days=1)).date()],
                  "historical_halt_evidence": [True]}).write_parquet(reference)
    summary_path = reference.with_suffix(".summary.json")
    summary = json.loads(summary_path.read_text())
    raw = reference.read_bytes()
    summary.update(rows=1, output_receipt={"size": len(raw), "sha256": hashlib.sha256(raw).hexdigest()})
    summary_path.write_text(json.dumps(summary))
    assert setup.publish()["trading_count"] == 2
    reference.write_bytes(b"corrupt canonical reference")
    with pytest.raises(universe.TWTradingUniversePending):
        setup.publish(force=True)
    assert universe.load_current_universe(DAY)["trading_count"] == 2


def test_corporate_suspension_uses_receipted_logical_generation_not_stale_base(setup):
    import polars as pl
    from stockagent.data.parquet_lineage import ParquetLineage
    from stockagent.data.working_parquet import store_table

    reference = setup.root.parent / "tw_share_replacement_reference.parquet"
    frame = pl.DataFrame({"symbol": ["2330"], "suspension_date": [setup.clock[0].date()],
                          "resume_date": [(setup.clock[0] + timedelta(days=1)).date()],
                          "historical_halt_evidence": [True]})
    store_table(reference, frame.to_arrow(), source_identity={
        "contract": "provider_native_working_table_v1", "root": "data_tw_public",
        "logical_name": reference.name}, partition_rows=1)
    assert pl.read_parquet(reference).is_empty()
    with ParquetLineage(reference) as lineage:
        identity = lineage.identity
        first, part = identity["files"]
    summary_path = reference.with_suffix(".summary.json")
    summary = json.loads(summary_path.read_text())
    summary.update(rows=1, output_receipt={"path": str(reference.parent / first["path"]),
        "size": first["bytes"], "sha256": first["sha256"], "source_byte_lineage": identity})
    summary_path.write_text(json.dumps(summary))
    published = setup.publish()
    assert published["trading_count"] == 2
    sources = published["sources"]
    assert sources["share_replacement_reference"]["sha256"] == first["sha256"]
    assert sources["share_replacement_reference_part_0001"]["sha256"] == part["sha256"]
    assert universe.load_current_universe(DAY)["trading_count"] == 2
    summary["output_receipt"]["source_byte_lineage"]["rows"] = 2
    summary_path.write_text(json.dumps(summary))
    with pytest.raises(universe.TWTradingUniversePending, match="未通過來源驗收"):
        setup.publish(force=True)
    assert universe.load_current_universe(DAY)["trading_count"] == 2


def test_public_scope_is_current_dated_and_contains_no_local_paths(setup):
    assert universe.public_current_universe(DAY)["status"] == "waiting_source"
    setup.publish()
    public = universe.public_current_universe(DAY)
    assert public["trading_count"] == 3 and public["historical_pit_claim"] is False
    assert public["venue_trading_counts"] == {"twse": 2, "tpex": 1}
    assert "raw_path" not in json.dumps(public) and "sources" not in public


def test_terminal_notice_reconciles_stale_isin_without_a_missing_quote_heuristic(setup, monkeypatch, tmp_path):
    old = setup.publish()
    url = "https://twmonthly.twse.com.tw/backEpaper/contentDemo/00000000000000000000000000000000"
    config = tmp_path / "terminal.json"
    spec = {"symbol": "2330", "effective_date": DAY, "url": url}
    config.write_text(json.dumps({"contract": universe.TERMINAL_NOTICE_CONTRACT, "notices": [spec]}))
    monkeypatch.setattr(universe, "TERMINAL_NOTICE_CONFIG", config)
    assert universe._terminal_notices("2026-10-12") == []
    setup.by_url[url] = ("<h4>TWSE has announced that An Issuer (code：2330) will be delisted "
                         "and suspend the public issuance on October 13, 2026</h4>").encode()
    new = setup.publish()
    assert new["trading_count"] == old["trading_count"] - 1
    assert new["registry_count"] == old["registry_count"]
    assert not any(row["symbol"] == "2330" for row in new["records"])
    key = universe._terminal_notice_key(spec)
    assert new["sources"][key]["url"] == url
    proof = new["sources"][universe.MEMBERSHIP_SOURCE]
    record = next(row for row in json.loads(Path(proof["raw_path"]).read_bytes())["excluded_records"]
                  if row["symbol"] == "2330")
    assert (record["exclusion_reason"], record["effective_date"], record["source_key"]) == (
        "official_terminal_delisting_effective", DAY, key)
    assert universe.load_current_universe(DAY)["fingerprint"] == new["fingerprint"]
    with pytest.raises(ValueError, match="does not confirm symbol and effective date"):
        universe._verify_terminal_notice(setup.by_url[url], spec | {"effective_date": "2026-10-14"})


@pytest.mark.parametrize("fault", ["date", "count", "fingerprint", "schema", "duplicate", "raw"])
def test_bad_receipt_is_unknown_not_a_smaller_market(setup, fault):
    payload = setup.publish()
    if fault == "date":
        payload["observed_at_taipei"] = "2026-10-12T08:30:00+08:00"
    elif fault == "count":
        payload["trading_count"] = 2
    elif fault == "schema":
        payload["schema_version"] = 999
    elif fault == "duplicate":
        payload["records"].append(payload["records"][0].copy())
        payload["fingerprint"] = universe._identity(payload)
    elif fault == "raw":
        from pathlib import Path
        Path(payload["sources"]["twse_registry"]["raw_path"]).write_bytes(b"corrupted source")
    else:
        payload["fingerprint"] = "0" * 64
    universe.receipt_path(DAY).write_text(json.dumps(payload))
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)


def test_current_registry_cannot_be_used_as_historical_pit(setup):
    setup.publish()
    setup.clock[0] += timedelta(days=1)
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)
    with pytest.raises(ValueError, match="backdated"):
        universe.refresh_current_universe(DAY)


@pytest.mark.parametrize("failure", ["network", "schema"])
def test_failed_refresh_keeps_accepted_pointer_and_retains_raw_evidence(setup, failure):
    setup.publish()
    before = universe.receipt_path(DAY).read_bytes()
    def fetch(url):
        if url == universe.SOURCES["twse_halts"]:
            if failure == "network":
                raise TimeoutError("test timeout")
            return b'{"wrong_schema":true}'
        return setup.by_url[url]
    with pytest.raises(universe.TWTradingUniversePending):
        universe.refresh_current_universe(DAY, force=True, fetch=fetch)
    assert universe.receipt_path(DAY).read_bytes() == before
    status = json.loads((universe.receipt_path(DAY).parent / "refresh_status.json").read_text())
    assert status["status"] == ("waiting_source" if failure == "network" else "invalid_source")
    assert "twse_registry" in status["sources"]
    assert universe.load_current_universe(DAY)["trading_count"] == 3


def test_refresh_singleflight_and_runtime_never_performs_http(setup, monkeypatch):
    calls = []
    def fetch(url):
        calls.append(url)
        return setup.by_url[url]
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(pool.map(lambda _: universe.refresh_current_universe(DAY, max_age_seconds=900, fetch=fetch), range(4)))
    assert len(calls) == len(universe.SOURCES) and len({r["fingerprint"] for r in receipts}) == 1
    monkeypatch.setattr(universe, "_fetch", lambda _: pytest.fail("network in hot path"))
    for _ in range(5):
        assert universe.opening_scope(["2330"], DAY)[0].all()
    setup.clock[0] += timedelta(minutes=16)
    universe.refresh_current_universe(DAY, max_age_seconds=900, fetch=fetch)
    assert len(calls) == len(universe.SOURCES) + len(universe.SOURCES) - 2
    assert len(list((universe.receipt_path(DAY).parent / "generations").glob("*.json"))) == 2


def test_final_arm_requires_fresh_source_clocks_and_never_takes_the_writer_lease(setup, monkeypatch):
    setup.clock[0] += timedelta(seconds=7)
    first = setup.publish()
    # The older generation is still within its 15-minute TTL at 08:45.
    floor = setup.clock[0].replace(minute=45, second=0)
    setup.clock[0] = floor
    assert universe.load_preopen_universe(DAY, final_arm=False)["fingerprint"] == first["fingerprint"]
    with pytest.raises(universe.TWTradingUniversePending, match="08:45"):
        universe.load_preopen_universe(DAY, final_arm=True)

    requests = []
    def fetch(url):
        requests.append(url)
        return setup.by_url[url]
    accepted = universe.refresh_current_universe(
        DAY, max_age_seconds=900, fetch=fetch, status_observed_since=floor,
    )
    assert accepted["fingerprint"] != first["fingerprint"]
    assert set(requests) == {universe.SOURCES[name] for name in universe._SHORT_LIVED_STATUS_SOURCES}
    assert all(datetime.fromisoformat(accepted["sources"][name]["observed_at_taipei"]) >= floor
               for name in universe._SHORT_LIVED_STATUS_SOURCES)
    monkeypatch.setattr(universe, "refresh_current_universe", lambda *a, **kw: pytest.fail("consumer refresh"))
    monkeypatch.setattr(universe, "_fetch", lambda _: pytest.fail("consumer HTTP"))
    with ThreadPoolExecutor(max_workers=8) as pool:
        readers = list(pool.map(lambda _: universe.load_preopen_universe(DAY, final_arm=True), range(8)))
    assert {row["fingerprint"] for row in readers} == {accepted["fingerprint"]}


def test_final_arm_does_not_hide_a_later_failed_official_refresh(setup):
    setup.clock[0] = setup.clock[0].replace(minute=45)
    accepted = setup.publish(status_observed_since=setup.clock[0])
    setup.clock[0] += timedelta(minutes=10)
    setup.by_url.pop(universe.SOURCES["twse_halts"])
    with pytest.raises(universe.TWTradingUniversePending):
        setup.publish(force=True)
    assert universe.load_preopen_universe(DAY, final_arm=False)["fingerprint"] == accepted["fingerprint"]
    with pytest.raises(universe.TWTradingUniversePending, match="最新清冊來源"):
        universe.load_preopen_universe(DAY, final_arm=True)


def test_recorded_diagnostics_pin_original_generation_without_relaxing_live_admission(setup, monkeypatch):
    first = setup.publish()
    setup.clock[0] += timedelta(minutes=16)
    second = setup.publish(max_age_seconds=900)
    assert first["fingerprint"] != second["fingerprint"]
    setup.clock[0] += timedelta(days=1)
    monkeypatch.setattr(universe, "_fetch", lambda _: pytest.fail("archived diagnostics must not fetch"))
    recorded = universe.load_recorded_universe(DAY, expected_fingerprint=first["fingerprint"])
    assert recorded == first
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_recorded_universe(DAY, expected_fingerprint="f" * 64)
    with pytest.raises(ValueError):
        universe.load_recorded_universe(DAY, expected_fingerprint="")


def test_failed_aggregate_retries_only_missing_transport_preserving_success_clocks(setup):
    calls = []
    broken = [True]
    def fetch(url):
        calls.append(url)
        if url == universe.SOURCES["twse_suspensions"] and broken[0]:
            raise TimeoutError("isolated temporary outage")
        return setup.by_url[url]
    with pytest.raises(universe.TWTradingUniversePending):
        universe.refresh_current_universe(DAY, fetch=fetch)
    broken[0] = False
    setup.clock[0] += timedelta(seconds=5)
    result = universe.refresh_current_universe(DAY, fetch=fetch)
    assert len(calls) == len(universe.SOURCES) + 1
    assert result["sources"]["twse_registry"]["observed_at_taipei"].endswith("08:30:00+08:00")
    assert result["sources"]["twse_suspensions"]["observed_at_taipei"].endswith("08:30:05+08:00")


def test_invalid_schema_is_refetched_not_cached_until_ttl(setup):
    calls = []
    broken = [True]
    def fetch(url):
        calls.append(url)
        if url == universe.SOURCES["twse_suspensions"] and broken[0]:
            return b'{"stat":"bad"}'
        return setup.by_url[url]
    with pytest.raises(universe.TWTradingUniversePending):
        universe.refresh_current_universe(DAY, fetch=fetch)
    broken[0] = False
    universe.refresh_current_universe(DAY, fetch=fetch)
    assert len(calls) == len(universe.SOURCES) + 1


def snapshot(symbols):
    stamp = int(datetime.fromisoformat(DAY + "T09:01:00+08:00").timestamp() * 1000)
    return quotes.PriceSnapshot(prices=np.full(len(symbols), 100.), open_prices=np.full(len(symbols), 100.), source="twse_tpex:mis", available_mask=np.ones(len(symbols), dtype=bool), available_count=len(symbols), requested_count=len(symbols), timestamps_ms=np.full(len(symbols), stamp, dtype=np.int64))


def test_opening_fan_in_fetches_official_symbols_not_in_model(setup, monkeypatch):
    setup.publish()
    setup.clock[0] = setup.clock[0].replace(hour=9, minute=1)
    calls = []
    def mis(requested, fallback, **kwargs):
        calls.append(list(requested))
        return snapshot(requested)
    monkeypatch.setattr(quotes, "fetch_tw_mis_last_prices", mis)
    monkeypatch.setattr(signals, "fetch_shared_day_trade_stock_snapshots", lambda symbols, fallback, **kw: snapshot(symbols))
    monkeypatch.setattr(acquisition, "optional_opening_providers", lambda: {})
    owner = acquisition.OpeningPriceFanIn()
    monkeypatch.setattr(acquisition, "OPENING_FAN_IN", owner)
    try:
        _, scope = universe.opening_scope(["2330"], DAY)
        result = signals._price_snapshot(source="tw", symbols=["2330"], fallback_prices=np.asarray([99.]), parquet_root=setup.root, prices_csv=None, yahoo_chunk_size=80, require_official_tw_session_open=True, tw_trading_universe=scope)
        assert result.open_prices.tolist() == [100.]
        assert result.requested_count == 1
        assert result.transport_timing["official_trading_universe"]["official_trading_count"] == 3
        # The broker can satisfy quorum while the already-dispatched MIS job
        # is still queued. Verify the full source lifecycle before its calls.
        assert owner.wait_idle(timeout_seconds=1)
        assert calls == [["0050", "2330", "6488"]]
    finally:
        owner.close()


def test_official_opening_source_bootstraps_without_model_receipt_or_source_read_lock(setup, monkeypatch):
    import fcntl
    setup.publish()
    setup.clock[0] = setup.clock[0].replace(hour=9, minute=1)
    path = quotes._tw_mis_opening_receipt_path(DAY)
    assert not path.exists()
    calls = []
    seeds = []
    original_seed = quotes.seed_tw_opening_snapshot_cache
    def seed(*args, **kwargs):
        seeds.append(kwargs.get("persist", True))
        return original_seed(*args, **kwargs)
    monkeypatch.setattr(quotes, "seed_tw_opening_snapshot_cache", seed)
    def provider(names, values, progress):
        assert seeds[0] is False, "empty scope persistence must not block the initial HTTP requests"
        calls.append(list(names))
        return snapshot(names)
    monkeypatch.setattr(acquisition, "configured_opening_providers", lambda *_: {"official_mis": provider})
    owner = acquisition.OpeningPriceFanIn()
    monkeypatch.setattr(acquisition, "OPENING_FAN_IN", owner)
    lock = setup.root.parent.parent / ".locks" / "tw-public-refresh.lock"
    lock.parent.mkdir()
    try:
        with lock.open("a+") as writer:
            fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = quotes.repair_tw_opening_snapshot_receipt(parquet_root=setup.root, session_date=DAY)
        assert result["status"] == "complete" and result["requested_count"] == 3
        assert result["bootstrapped_from_official_universe"]
        assert calls == [["0050", "2330", "6488"]]
        assert owner.wait_idle(timeout_seconds=1)
        receipt = json.loads(path.read_bytes())
        assert receipt["requested_symbols"] == ["0050", "2330", "6488"]
        assert set(receipt["rows"]) == set(receipt["requested_symbols"])
    finally:
        owner.close()


@pytest.mark.parametrize("kind", ["foreign_root", "corrupt", "missing_authority", "preopen"])
def test_official_source_bootstrap_never_overwrites_foreign_corrupt_or_unqualified_receipt(setup, monkeypatch, kind):
    if kind != "missing_authority":
        setup.publish()
    setup.clock[0] = setup.clock[0].replace(hour=8 if kind == "preopen" else 9, minute=59 if kind == "preopen" else 1)
    path = quotes._tw_mis_opening_receipt_path(DAY)
    if kind in {"foreign_root", "corrupt"}:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"{" if kind == "corrupt" else json.dumps({"parquet_root": "foreign-root", "session_date": DAY}).encode())
    before = path.read_bytes() if path.exists() else None
    monkeypatch.setattr(acquisition, "configured_opening_providers", lambda *_: pytest.fail("unqualified scope cannot query"))
    if kind == "missing_authority":
        with pytest.raises(universe.TWTradingUniversePending):
            quotes.repair_tw_opening_snapshot_receipt(parquet_root=setup.root, session_date=DAY)
    else:
        result = quotes.repair_tw_opening_snapshot_receipt(parquet_root=setup.root, session_date=DAY)
        assert result["status"] == "not_started"
    assert (path.read_bytes() if path.exists() else None) == before


def test_receipt_counts_official_scope_and_preserves_excluded_observations(setup):
    setup.publish()
    setup.clock[0] = setup.clock[0].replace(hour=9, minute=1)
    quotes.seed_tw_opening_snapshot_cache(["2330", "0050", "6488", "8888"], snapshot(["2330", "0050", "6488", "8888"]), parquet_root=setup.root, session_date=DAY)
    path = quotes._tw_mis_opening_receipt_path(DAY)
    payload = json.loads(path.read_text())
    assert payload["requested_symbols"] == ["0050", "2330", "6488"]
    assert payload["valid_open_count"] == 3 and payload["row_count"] == 4
    assert payload["out_of_scope_observed_count"] == 1
    assert "8888" in payload["rows"]
    status = quotes.tw_mis_opening_receipt_status(parquet_root=setup.root, session_date=DAY)
    assert status["valid_open_count"] == 3 and status["complete"]
    before = path.read_bytes()
    quotes.persist_tw_opening_snapshot_cache(parquet_root=setup.root, session_date=DAY)
    assert path.read_bytes() == before
    # Changes to official membership republish scope even without new prices.
    setup.by_url[universe.SOURCES["twse_halts"]] = b"[]"
    setup.clock[0] += timedelta(seconds=1)
    setup.publish(force=True)
    quotes.persist_tw_opening_snapshot_cache(parquet_root=setup.root, session_date=DAY)
    assert json.loads(path.read_text())["requested_count"] == 4
    generations = list((path.parent / "scope_generations").glob("*.json"))
    assert len(generations) == 1 and generations[0].read_bytes() == before


def test_scope_only_directory_failure_requires_a_new_durable_barrier(setup, monkeypatch):
    setup.publish()
    setup.clock[0] = setup.clock[0].replace(hour=9, minute=1)
    quotes.seed_tw_opening_snapshot_cache(["2330", "0050", "6488"],
        snapshot(["2330", "0050", "6488"]), parquet_root=setup.root, session_date=DAY)
    assert not quotes._TW_MIS_OPENING_DIRTY
    path = quotes._tw_mis_opening_receipt_path(DAY)
    before = path.read_bytes()
    setup.by_url[universe.SOURCES["twse_halts"]] = b"[]"
    setup.clock[0] += timedelta(seconds=1)
    authority = setup.publish(force=True)
    replaced_receipt = []
    original_replace, original_sync = os.replace, os.fsync
    timings = {}

    def replace(source, destination):
        original_replace(source, destination)
        if Path(destination) == path:
            replaced_receipt.append(True)

    def sync(fd):
        if replaced_receipt and stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("scope-only directory barrier failed after rename")
        original_sync(fd)

    with monkeypatch.context() as patcher:
        patcher.setattr(os, "replace", replace)
        patcher.setattr(os, "fsync", sync)
        with pytest.raises(OSError, match="scope-only directory barrier"):
            quotes.persist_tw_opening_snapshot_cache(parquet_root=setup.root,
                session_date=DAY, timings=timings)
    # The new fingerprint is already visible, but visibility is not durability.
    assert json.loads(path.read_bytes())["official_trading_universe"]["fingerprint"] == authority["fingerprint"]
    assert quotes._TW_MIS_OPENING_DIRTY
    assert not timings
    barriers = []

    def retry_sync(fd):
        barriers.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
        original_sync(fd)

    monkeypatch.setattr(os, "fsync", retry_sync)
    quotes.persist_tw_opening_snapshot_cache(parquet_root=setup.root, session_date=DAY, timings=timings)
    assert barriers == ["file", "directory"]
    assert timings["receipt_written"] and not quotes._TW_MIS_OPENING_DIRTY
    assert json.loads(path.read_bytes())["requested_count"] == 4
    assert set(json.loads(path.read_bytes())["rows"]) == {"2330", "0050", "6488"}
    generations = list((path.parent / "scope_generations").glob("*.json"))
    assert len(generations) == 1 and generations[0].read_bytes() == before


def catalog_content(symbols=("006201",), *, day=DAY):
    return json.dumps({"date": day.replace("-", ""),
        "stat": "ok" if symbols else "暫無相關商品",
        "tables": [{"fields": ["證券代號", "ETF簡稱", "上櫃日期"],
                    "totalCount": len(symbols),
                    "data": [[symbol, "測試ETF", "100/01/27"] for symbol in symbols]}]}, ensure_ascii=False).encode()


@pytest.fixture
def daily_setup(setup, monkeypatch):
    from scripts import refresh_tw_trading_universe as daily
    from stockagent.live import market_status
    monkeypatch.setattr(daily, "datetime", universe.datetime)
    monkeypatch.setattr(universe, "_fetch", setup.by_url.__getitem__)
    monkeypatch.setattr(daily, "_fetch_official", lambda url:
        setup.by_url[url] if url in setup.by_url else catalog_content())
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *args, **kwargs:
        SimpleNamespace(status="scheduled_open", reason="verified test calendar", is_session=True))
    setup.by_url[universe.SOURCES["tpex_registry"]] = registry("otc",
        [("6488", "環球晶", "2011/10/18"), ("5285", "界霖", "2010/06/01")],
        [("006201", "元大富櫃50", "2011/01/27")])
    setup.by_url.update({url: catalog_content() for url in daily.TPEX_ETF_CATALOGS.values()})
    return daily, setup


@pytest.mark.parametrize("status", ["closed", "unknown"])
def test_daily_calendar_gate_never_fetches_or_promotes(daily_setup, monkeypatch, status):
    from stockagent.live import market_status
    daily, setup = daily_setup
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda *args, **kwargs:
        SimpleNamespace(status=status, reason="test source decision", is_session=False))
    monkeypatch.setattr(universe, "refresh_current_universe", lambda *args, **kwargs: pytest.fail("closed/unknown day fetch"))
    result = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert result["status"] == ("closed" if status == "closed" else "waiting_calendar")
    assert not universe.receipt_path(DAY).exists()
    assert result["broker_orders"] == 0 and result["ledger_modified"] is False
    assert daily.publish_update(result).is_file()


@pytest.mark.parametrize("clock", ["08:57:00", "08:58:00", "08:59:59", "09:00:00", "09:09:59"])
def test_boot_catchup_does_not_compete_with_opening(daily_setup, monkeypatch, clock):
    daily, setup = daily_setup
    monkeypatch.setattr(universe, "refresh_current_universe", lambda *args, **kwargs: pytest.fail("protected open fetch"))
    result = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root,
        now=datetime.fromisoformat(DAY + "T" + clock + "+08:00"))
    assert result["status"] == "deferred_protected_opening"
    assert not universe.receipt_path(DAY).exists()


def test_daily_update_reuses_canonical_receipts_and_source_cache(daily_setup, monkeypatch):
    daily, setup = daily_setup
    requests = []
    def fetch(url):
        if url in daily.TPEX_ETF_CATALOGS.values():
            requests.append(url)
        return setup.by_url[url]
    monkeypatch.setattr(daily, "_fetch_official", fetch)
    first = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    before = universe.receipt_path(DAY).read_bytes()
    second = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert first["status"] == second["status"] == "ready"
    assert len(requests) == len(daily.TPEX_ETF_CATALOGS)
    assert first["fingerprint"] == second["fingerprint"] == universe.load_current_universe(DAY)["fingerprint"]
    assert universe.receipt_path(DAY).read_bytes() == before
    assert first["catalog_audit"]["catalog_count"] == 1  # Categories overlap.
    setup.clock[0] += timedelta(minutes=16)
    third = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert third["status"] == "ready" and len(requests) == 2 * len(daily.TPEX_ETF_CATALOGS)


def test_daily_active_product_policy_corrects_stale_isin_with_full_receipts(daily_setup):
    daily, setup = daily_setup
    setup.by_url[universe.SOURCES["tpex_registry"]] = registry("otc",
        [("6488", "環球晶", "2011/10/18")],
        [("006201", "元大富櫃50", "2011/01/27"), ("00838B", "已終止但ISIN仍保留", "2019/06/13")])
    result = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert result["status"] == "ready"
    assert result["catalog_audit"]["status"] == "resolved"
    assert result["catalog_audit"]["only_isin"] == ["00838B"]
    assert result["catalog_audit"]["isin_count"] == 2 and result["catalog_audit"]["catalog_count"] == 1
    assert result["catalog_audit"]["resolved_excluded_symbols"] == ["00838B"]
    assert result["catalog_audit"]["only_catalog"] == []
    assert result["catalog_audit"]["runtime_membership_changed"] is False
    assert "00838B" not in universe.opening_scope([], DAY)[1]["symbols"]
    accepted = universe.load_current_universe(DAY)
    assert accepted["membership_contract"] == universe.MEMBERSHIP_CONTRACT
    assert accepted["excluded_count"] == 1 and result["excluded_count"] == 1
    policy = json.loads(Path(accepted["sources"][universe.MEMBERSHIP_SOURCE]["raw_path"]).read_bytes())
    assert [row["symbol"] for row in policy["excluded_records"]] == ["00838B"]


def test_daily_audit_reuses_accepted_policy_without_second_catalog_fetch_or_parse(daily_setup, monkeypatch):
    daily, setup = daily_setup
    first = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    monkeypatch.setattr(daily, "audit_tpex_etf_catalog", lambda *a, **kw: pytest.fail("redundant ingestion audit"))
    monkeypatch.setattr(daily, "_fetch_official", lambda *a, **kw: pytest.fail("redundant provider request"))
    second = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert second["status"] == "ready" and second["fingerprint"] == first["fingerprint"]
    assert second["catalog_audit"]["additional_provider_requests"] == 0


def test_daily_source_failure_keeps_accepted_pointer(daily_setup, monkeypatch):
    daily, setup = daily_setup
    daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    before = universe.receipt_path(DAY).read_bytes()
    setup.clock[0] += timedelta(minutes=16)
    def unavailable(_url):
        raise TimeoutError("unavailable upstream")
    monkeypatch.setattr(daily, "_fetch_official", unavailable)
    result = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert result["status"] == "waiting_source"
    assert universe.receipt_path(DAY).read_bytes() == before
    # Even after a later run replaces latest.json, this observation explains
    # the earlier failure using the original content-addressed receipt.
    owner_root = universe.receipt_path(DAY).parent
    pinned = owner_root / "refresh_attempts" / (result["source_attempt_id"] + ".json")
    proof = json.loads(pinned.read_bytes())
    assert proof["status"] == "waiting_source" and proof["session_date"] == DAY and proof["failures"]
    universe._publish_refresh_status(owner_root, {"status":"ready", "session_date":DAY})
    assert json.loads(pinned.read_bytes()) == proof


def test_catalog_retry_preserves_success_and_never_reports_partial_union(daily_setup, monkeypatch):
    daily, setup = daily_setup
    calls = []
    broken = [True]
    def fetch(url):
        calls.append(url)
        if url == daily.TPEX_ETF_CATALOGS["bond"] and broken[0]:
            raise TimeoutError("test outage")
        return catalog_content()
    records = [{"symbol": "006201", "market": "tpex", "security_type": "etf"}]
    first = daily.audit_tpex_etf_catalog(records, DAY, fetch=fetch)
    assert first["status"] == "waiting_source" and first["catalog_count"] is None
    assert first["only_isin"] is None
    broken[0] = False
    second = daily.audit_tpex_etf_catalog(records, DAY, fetch=fetch)
    assert second["status"] == "matched" and second["catalog_count"] == 1
    assert len(calls) == len(daily.TPEX_ETF_CATALOGS) + 1


@pytest.mark.parametrize("fault", ["date", "schema", "count", "status", "empty_status", "duplicate", "missing_date", "wrong_type", "truncated"])
def test_catalog_parser_rejects_incomplete_or_ambiguous_sources(fault):
    from scripts import refresh_tw_trading_universe as daily
    p = json.loads(catalog_content())
    table = p["tables"][0]
    if fault == "date": p["date"] = "20261012"
    elif fault == "schema": table["fields"] = ["changed"]
    elif fault == "count": table["totalCount"] = 2
    elif fault == "status": p["stat"] = "bad"
    elif fault == "empty_status": table.update(data=[], totalCount=0)
    elif fault == "duplicate": table["data"] *= 2; table["totalCount"] = 2
    elif fault == "missing_date": table["data"][0][2] = ""
    elif fault == "wrong_type": table["data"][0][0] = "2330"
    else: table["data"][0].pop()
    with pytest.raises(ValueError):
        daily.parse_tpex_etf_catalog(json.dumps(p).encode(), DAY)


def test_catalog_accepts_explicit_empty_and_filters_future_listing():
    from scripts import refresh_tw_trading_universe as daily
    assert daily.parse_tpex_etf_catalog(catalog_content(()), DAY) == set()
    p = json.loads(catalog_content())
    p["tables"][0]["data"][0][2] = "115/10/14"
    assert daily.parse_tpex_etf_catalog(json.dumps(p).encode(), DAY) == set()


def test_catalog_cache_tamper_is_refetched_not_trusted(daily_setup):
    daily, _setup = daily_setup
    calls = []
    def fetch(url):
        calls.append(url)
        return catalog_content()
    records = [{"symbol": "006201", "market": "tpex", "security_type": "etf"}]
    daily.audit_tpex_etf_catalog(records, DAY, fetch=fetch)
    path = universe.receipt_path(DAY).parent / "source_state" / DAY / "tpex_etf_bond.json"
    source = json.loads(path.read_bytes())
    Path(source["raw_path"]).write_bytes(b"tampered source")
    assert daily.audit_tpex_etf_catalog(records, DAY, fetch=fetch)["status"] == "matched"
    assert len(calls) == len(daily.TPEX_ETF_CATALOGS) + 1


@pytest.mark.parametrize("status,code", [("ready", 0), ("closed", 0), ("waiting_source", 75),
    ("waiting_calendar", 75), ("degraded_catalog_waiting_source", 75), ("degraded_catalog_conflict", 65)])
def test_daily_cli_distinguishes_transient_failure_from_source_conflict(daily_setup, monkeypatch, status, code):
    daily, _setup = daily_setup
    monkeypatch.setattr(daily.sys, "argv", ["refresh_tw_trading_universe.py", "--scheduled", "--session-date", DAY])
    monkeypatch.setattr(daily, "scheduled_refresh", lambda **kwargs: {"session_date": DAY, "status": status})
    assert daily.main() == code


def test_daily_does_not_backdate_or_refresh_scope_after_open(daily_setup, monkeypatch):
    daily, setup = daily_setup
    first = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    before = universe.receipt_path(DAY).read_bytes()
    setup.clock[0] = setup.clock[0].replace(hour=9, minute=15)
    monkeypatch.setattr(universe, "_fetch", lambda url: pytest.fail("already accepted opening scope refetch"))
    later = daily.scheduled_refresh(session_date=DAY, parquet_root=setup.root)
    assert later["fingerprint"] == first["fingerprint"]
    assert universe.receipt_path(DAY).read_bytes() == before
    with pytest.raises(ValueError, match="backdated"):
        daily.scheduled_refresh(session_date="2026-10-12", parquet_root=setup.root)


def test_daily_universe_timer_is_independent_and_protects_opening():
    root = Path(__file__).resolve().parents[1]
    service = (root / "deploy/systemd/stockagent-tw-trading-universe.service.in").read_text()
    timer = (root / "deploy/systemd/stockagent-tw-trading-universe.timer.in").read_text()
    watch = (root / "deploy/systemd/stockagent-tw-trading-universe.path.in").read_text()
    installer = (root / "scripts/install_tw_public_publication_services.sh").read_text()
    assert "--scheduled" in service and "--force" not in service
    assert "discord-bot.service" not in service and "simulation.service" not in service
    assert "RestartSec=30s" in service and "StartLimitBurst=3" in service
    assert "SuccessExitStatus=75" in service
    assert "RestartPreventExitStatus=65 75" in service
    assert "08:30:00 Asia/Taipei" in timer and "08:55:00 Asia/Taipei" in timer
    for checkpoint in ("09:45:00", "10..12:15,45:00", "13:15:00"):
        assert f"OnCalendar=Mon..Fri *-*-* {checkpoint} Asia/Taipei" in timer
    assert "09:00:" not in timer and "Persistent=true" in timer and "OnBootSec=90s" in timer
    assert "--universe-only" in installer and "scoped_universe_install=true" in installer
    assert [line for line in watch.splitlines() if line.startswith("Path")] == [
        "PathChanged=/srv/stockagent-live/data_tw_public/tw_share_replacement_reference.summary.json",
        "PathChanged=/srv/stockagent-live/data_tw_public/execution_actions/tw_share_replacement_reference.summary.json"]
    assert "Unit=stockagent-tw-trading-universe.service" in watch and "stockagent-tw-trading-universe.path" in installer


@pytest.mark.parametrize("fault", [None, "stale", "single_market", "future_observation", "corrupt_raw"])
def test_current_suspensions_do_not_depend_on_historical_merge(setup, tmp_path, fault):
    from test_merge_tw_share_replacement_reference import _accepted, _row
    from datetime import date
    root = setup.root.parent
    name = "tw_share_replacement_reference.summary.json"
    historical = json.loads((root / name).read_bytes())
    historical["coverage_end"] = "2026-10-12"
    (root / name).write_text(json.dumps(historical))
    tail = root / "execution_actions"
    _accepted(tail, rows=[_row("2330", date(2026, 10, 15))], start=date(2026, 1, 1), end=date.fromisoformat(DAY))
    proof = json.loads((tail / name).read_bytes())
    proof.update(generated_at_utc="2026-10-13T00:00:00+00:00", announced_resumption_query_end="2027-01-01")
    proof["output_receipt"]["size"] = (tail / "tw_share_replacement_reference.parquet").stat().st_size
    proof["raw_receipt_manifest"]["size"] = (tail / proof["raw_receipt_manifest"]["relative_path"]).stat().st_size
    if fault == "stale":
        proof["coverage_end"] = "2026-10-12"
    if fault == "single_market":
        proof["covered_markets"] = ["twse"]
    if fault == "future_observation":
        proof["generated_at_utc"] = "2026-10-13T08:00:00+00:00"
    (tail / name).write_text(json.dumps(proof))
    if fault == "corrupt_raw":
        (tail / "raw/tw_share_replacement_reference/source.json").write_text("bad")
    archive = tmp_path / "archive"
    archive.mkdir()
    if fault:
        with pytest.raises(ValueError):
            universe.corporate_suspension_evidence(setup.root, setup.clock[0], archive)
    else:
        halted, sources = universe.corporate_suspension_evidence(setup.root, setup.clock[0], archive)
        assert halted == {"2330"} and all(s["upstream_scope"] == "accepted_current_action_tail" for s in sources.values())
    assert json.loads((root / name).read_bytes()) == historical


def test_current_catalog_membership_is_generic_for_both_venues(setup):
    setup.by_url[universe.SOURCES["twse_registry"]] = registry("listed",
        [("2330", "台積電", "1994/09/05"), ("2303", "聯電", "1985/07/16")],
        [("0050", "元大台灣50", "2003/06/30"), ("0054", "舊商品", "2003/06/30")])
    setup.by_url[universe.SOURCES["tpex_registry"]] = registry("otc",
        [("6488", "環球晶", "2011/10/18"), ("5285", "界霖", "2010/06/01")],
        [("006201", "富櫃50", "2011/01/27"), ("009999", "另一個不在現行目錄的商品", "2019/01/01")])
    setup.by_url.update({url: catalog_content() for url in universe.TPEX_ETF_CATALOGS.values()})
    accepted = setup.publish()
    policy = json.loads(Path(accepted["sources"][universe.MEMBERSHIP_SOURCE]["raw_path"]).read_bytes())
    assert (accepted["registry_count"], accepted["listed_count"], accepted["excluded_count"], accepted["trading_count"]) == (8, 6, 2, 4)
    assert [r["symbol"] for r in policy["excluded_records"]] == ["0054", "009999"]
    assert all(r["exclusion_reason"] == "not_in_complete_current_official_etf_catalog" for r in policy["excluded_records"])
    assert "006201" in universe.opening_scope([], DAY)[1]["symbols"]
    assert universe.public_current_universe(DAY)["membership_contract"] == universe.MEMBERSHIP_CONTRACT


@pytest.mark.parametrize("fault", ["network", "truncated", "stale_date"])
def test_missing_catalog_never_promotes_or_shrinks_and_retries_only_failed_source(setup, fault):
    accepted = setup.publish()
    before = universe.receipt_path(DAY).read_bytes()
    calls = []
    broken = [True]
    bad_url = universe.SOURCES["tpex_etf_bond"]
    def fetch(url):
        calls.append(url)
        if url == bad_url and broken[0]:
            if fault == "network": raise TimeoutError("bounded outage")
            if fault == "truncated": return b'{"date":'
            return catalog_content((), day="2026-10-12")
        return setup.by_url[url]
    with pytest.raises(universe.TWTradingUniversePending):
        universe.refresh_current_universe(DAY, force=True, fetch=fetch)
    assert universe.receipt_path(DAY).read_bytes() == before
    assert universe.load_current_universe(DAY)["fingerprint"] == accepted["fingerprint"]
    broken[0] = False
    universe.refresh_current_universe(DAY, fetch=fetch)
    # The forced failure refreshed all successful sources; only the invalid or
    # missing catalogue is fetched again, not two multi-MB registry pages.
    assert calls.count(bad_url) == 2
    assert len(calls) == len(universe.SOURCES) + 1


def test_new_catalog_product_forces_registry_retry_without_guessing_its_metadata(setup):
    setup.by_url[universe.SOURCES["twse_etf_catalog"]] = twse_catalog_content(("0050", "0051"))
    with pytest.raises(universe.TWTradingUniversePending):
        setup.publish()
    assert not universe.receipt_path(DAY).exists()
    setup.by_url[universe.SOURCES["twse_registry"]] = registry("listed",
        [("2330", "台積電", "1994/09/05"), ("2303", "聯電", "1985/07/16")],
        [("0050", "元大台灣50", "2003/06/30"), ("0051", "新同步商品", DAY)])
    calls = []
    def fetch(url):
        calls.append(url)
        return setup.by_url[url]
    result = universe.refresh_current_universe(DAY, fetch=fetch)
    assert set(calls) == {universe.SOURCES["twse_registry"], universe.SOURCES["tpex_registry"]}
    assert result["listed_count"] == 6 and "0051" in universe.opening_scope([], DAY)[1]["symbols"]


def test_twse_catalog_preserves_currency_counters_and_effective_listing_dates():
    payload = json.loads(twse_catalog_content())
    payload["data"].append(["2011.09.26(新臺幣)<br>2016.08.08(人民幣)",
        "006205(新臺幣)<br>00625K(人民幣)", "原幣ETF<br>人民幣ETF", "投信", "指數"])
    payload["data"].append(["2026.10.14", "00415A", "明日掛牌", "投信", "指數"])
    # Active ETFs need not track an index. Preserve the provider's NULL;
    # absence of an index name is not missing membership evidence.
    payload["data"].append(["2026.10.13", "00412A", "主動式ETF", "投信", None])
    assert universe.parse_twse_etf_catalog(json.dumps(payload).encode(), DAY) == {"0050", "006205", "00625K", "00412A"}


@pytest.mark.parametrize("fault", ["status", "schema", "empty", "duplicate", "mismatched_counters", "date", "wrong_type", "row_type", "root_type"])
def test_twse_catalog_rejects_bad_or_partial_product_tables(fault):
    payload = json.loads(twse_catalog_content())
    if fault == "status": payload["stat"] = "Error"
    elif fault == "schema": payload["fields"] = ["changed"]
    elif fault == "empty": payload["data"] = []
    elif fault == "duplicate": payload["data"] *= 2
    elif fault == "mismatched_counters": payload["data"][0][1] += "<br>00625K"
    elif fault == "date": payload["data"][0][0] = ""
    elif fault == "wrong_type": payload["data"][0][1] = "2330"
    elif fault == "row_type": payload["data"][0][0] = None
    else: payload = []
    with pytest.raises(ValueError):
        universe.parse_twse_etf_catalog(json.dumps(payload).encode(), DAY)


@pytest.mark.parametrize("fault", ["legacy_policy", "policy_binding", "omitted_stock", "wrong_exclusion_count",
    "source_clock", "policy_raw", "policy_root", "observation_clock", "effective_clock", "historical_claim"])
def test_reader_requires_current_policy_and_replays_membership_from_pinned_sources(setup, fault):
    payload = setup.publish()
    if fault == "legacy_policy": payload.pop("membership_contract")
    elif fault == "policy_binding": payload["sources"][universe.MEMBERSHIP_SOURCE]["contract"] = "old_policy"
    elif fault == "omitted_stock":
        payload["records"] = [r for r in payload["records"] if r["symbol"] != "2330"]
        payload["listed_count"] -= 1
        payload["trading_count"] -= 1
    elif fault == "wrong_exclusion_count": payload["excluded_count"] = 1
    elif fault == "source_clock": payload["sources"]["twse_etf_catalog"]["observed_at_taipei"] = "2026-10-12T08:00:00+08:00"
    elif fault == "observation_clock": payload["observed_at_taipei"] = "2026-10-13T08:20:00+08:00"
    elif fault == "effective_clock": payload["evaluated_at_taipei"] = "2026-10-13T09:20:00+08:00"
    elif fault == "historical_claim": payload["historical_pit_claim"] = True
    elif fault == "policy_root":
        source = payload["sources"][universe.MEMBERSHIP_SOURCE]
        Path(source["raw_path"]).write_bytes(b'[]')
        source.update(bytes=2, sha256=hashlib.sha256(b'[]').hexdigest())
    else: Path(payload["sources"][universe.MEMBERSHIP_SOURCE]["raw_path"]).write_bytes(b'{}')
    payload["fingerprint"] = universe._identity(payload)
    universe.receipt_path(DAY).write_text(json.dumps(payload))
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)


def test_non_object_receipt_is_pending_not_an_unhandled_attribute_error(setup):
    setup.publish()
    universe.receipt_path(DAY).write_bytes(b'[]')
    with pytest.raises(universe.TWTradingUniversePending):
        universe.load_current_universe(DAY)


def test_membership_contract_is_bound_without_changing_existing_reader_envelope(setup):
    payload = setup.publish()
    envelope = {key: payload[key] for key in ("contract", "session_date", "records", "sources")}
    assert hashlib.sha256(json.dumps(envelope, sort_keys=True, ensure_ascii=False,
        separators=(",", ":")).encode()).hexdigest() == payload["fingerprint"]
    assert payload["sources"][universe.MEMBERSHIP_SOURCE]["contract"] == universe.MEMBERSHIP_CONTRACT


def test_runtime_reader_verifies_projection_without_reparsing_ingestion_html(setup, monkeypatch):
    payload = setup.publish()
    for name in ("parse_registry", "parse_twse_etf_catalog", "parse_tpex_etf_catalog", "reconcile_active_etfs"):
        monkeypatch.setattr(universe, name, lambda *a, **kw: pytest.fail("ingestion on runtime read path"))
    assert universe.load_current_universe(DAY)["fingerprint"] == payload["fingerprint"]
    scope = universe.opening_scope(["2330", "00838B"], DAY)[1]
    assert "2330" in scope["symbols"] and "00838B" not in scope["symbols"]


def test_empty_complete_catalog_cannot_erase_registered_etf_market(daily_setup):
    daily, setup = daily_setup
    setup.by_url.update({url: catalog_content(()) for url in universe.TPEX_ETF_CATALOGS.values()})
    with pytest.raises(universe.TWTradingUniversePending):
        setup.publish()
    assert not universe.receipt_path(DAY).exists()
