from __future__ import annotations

from stockagent.data.working_parquet import path_exists,source_stat

from argparse import Namespace
from datetime import date
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys

from stockagent.data import polars_io as pl
import pytest

from downloader import download_tw_corporate_action_entitlements as entitlement_downloader
from downloader.download_tw_corporate_action_entitlements import (
    BulkDividendKey,
    DetailKey,
    ListingKey,
    StockDeliveryDetailKey,
    _collapse_bulk_event_rows,
    _mops_throttle_response,
    _record_raw_receipt_request,
    _requested_listing_keys,
    _reset_raw_receipt_requests,
    _verified_reference_receipt,
    _write_content_addressed_receipt_manifest,
    parse_mops_detail,
    parse_mops_bulk_dividends,
    parse_mops_listing,
    parse_mops_stock_delivery_detail,
    parse_mops_stock_delivery_listing,
    parse_etf_distributions,
    _collapse_etf_event_rows,
    _recover_retained_bulk_rows,
)


@pytest.mark.parametrize("case", [
    "matching", "existing_local", "previous_day", "incomplete", "wrong_parser", "request_mismatch",
    "body_changed", "manifest_changed", "symlink", "denial",
])
def test_same_session_request_reuse_never_substitutes_coverage(tmp_path, monkeypatch, case):
    m = entitlement_downloader
    donor = tmp_path / "tail"
    raw = donor / "raw/tw_corporate_action_entitlements"
    destination = tmp_path / "history/raw/tw_corporate_action_entitlements"
    args = Namespace(mode="daily", end_date="2026-12-01", same_session_receipt_dir=donor,
                     timeout=1, retries=0, _same_session_used={})
    key = ListingKey("twse", "2330", 115)
    src = m._stock_delivery_list_slot(raw, key, args)
    dst = m._stock_delivery_list_slot(destination, key, args)
    src.parent.mkdir(parents=True)
    req = m._stock_delivery_list_request(key)
    content = b"<html><table></table></html>" if case != "denial" else b"Too many query requests"
    src.write_bytes(content)
    m._reset_raw_receipt_requests()
    m._record_raw_receipt_request(src, url=m.MOPS_STOCK_DELIVERY_URL,
                                  data=({**req, "co_id":"2331"} if case == "request_mismatch" else req),
                                  content=content)
    ref = m._write_content_addressed_receipt_manifest(output_dir=donor, raw_root=raw)
    (donor / "tw_corporate_action_entitlements.summary.json").write_text(json.dumps({
        "coverage_end":"2026-11-30" if case == "previous_day" else args.end_date,
        "coverage_complete":case != "incomplete", "baseline_established":True, "failure_count":0,
        "parser_contract_version":0 if case == "wrong_parser" else m.PARSER_CONTRACT_VERSION,
        "raw_receipt_manifest":ref}))
    if case == "body_changed":
        src.write_bytes(content + b"changed")
    if case == "manifest_changed":
        (donor / ref["relative_path"]).write_bytes(b"{}\n")
    if case == "symlink":
        renamed = src.with_name("elsewhere")
        src.rename(renamed)
        src.symlink_to(renamed)
    if case == "existing_local":
        dst.parent.mkdir(parents=True)
        dst.write_bytes(b"newer current observation")
    args._same_session_sources = m._same_session_mops_sources(args)
    m._reset_raw_receipt_requests()
    if case not in ("matching", "existing_local"):
        monkeypatch.setattr(m, "_cached_or_post", lambda path, **kw: b"source fetch")
    actual = m._same_session_mops_or_post(dst, args, url=m.MOPS_STOCK_DELIVERY_URL, data=req)
    if case == "matching":
        assert actual == content and args._same_session_used == {dst: ref["sha256"]}
        assert m._write_content_addressed_receipt_manifest(output_dir=tmp_path / "history",
                                                            raw_root=destination)["entries"] == 1
        assert m._RAW_RECEIPT_REQUESTS[dst]["request"]["data"] == req
    elif case == "existing_local":
        assert actual == dst.read_bytes() == b"newer current observation" and not args._same_session_used
    else:
        assert actual == b"source fetch" and not dst.exists() and not args._same_session_used
    m._reset_raw_receipt_requests()


def test_bulk_loaded_code_fingerprint_matches_source_pyc_and_other_filenames():
    module = entitlement_downloader
    source = Path(module.__file__).read_bytes()
    expected = module._LOADED_MODULE_SHA256
    for filename in (module.__file__, "other-location.py"):
        assert module._loaded_code_identity(compile(source, filename, "exec", dont_inherit=True)) == expected
    changed = source.replace(b"PARSER_CONTRACT_VERSION = 4", b"PARSER_CONTRACT_VERSION = 999")
    assert changed != source
    assert module._loaded_code_identity(compile(changed, "other.py", "exec", dont_inherit=True)) != expected
    program = "from downloader import download_tw_corporate_action_entitlements as m; print(m._LOADED_MODULE_SHA256)"
    # Two independent real pyc imports, not another call on one code object.
    for _ in range(2):
        observed = subprocess.check_output([sys.executable, "-c", program], text=True, timeout=20).strip()
        assert observed == expected


def test_bulk_parse_cache_preserves_scalar_bits_dates_order_and_fresh_rows(tmp_path, monkeypatch):
    module = entitlement_downloader
    rows = [
        {"date": date(2024, 7, 3), "symbol": "2330", "amount": -0.0,
         "unknown": None, "complete": False, "sequence": 0},
        {"date": date(2024, 6, 3), "symbol": "0001", "amount": 0.1,
         "unknown": None, "complete": True, "sequence": 2},
    ]
    calls = []
    monkeypatch.setattr(module, "parse_mops_bulk_dividends",
                        lambda *_a, **_k: calls.append(1) or [row.copy() for row in rows])
    kwargs = dict(key=BulkDividendKey("twse", 113), cache_root=tmp_path)
    assert module._parse_mops_bulk_dividends_cached(b"same source", **kwargs) == rows
    cached = module._parse_mops_bulk_dividends_cached(b"same source", **kwargs)
    assert cached == rows and calls == [1]
    assert type(cached[0]["date"]) is date
    assert math.copysign(1, cached[0]["amount"]) == -1
    assert cached[1]["amount"].hex() == rows[1]["amount"].hex()
    cached[0]["symbol"] = "poison"
    assert module._parse_mops_bulk_dividends_cached(b"same source", **kwargs) == rows


@pytest.mark.parametrize("change", ["body", "market", "year", "code", "dependency"])
def test_bulk_parse_cache_invalidates_actual_input_and_loaded_implementation(tmp_path, monkeypatch, change):
    module = entitlement_downloader
    calls = []
    monkeypatch.setattr(module, "parse_mops_bulk_dividends", lambda *_a, **_k: calls.append(1) or [])
    kwargs = dict(key=BulkDividendKey("twse", 113), cache_root=tmp_path)
    assert module._parse_mops_bulk_dividends_cached(b"one", **kwargs) == []
    body = b"two" if change == "body" else b"one"
    if change == "market":
        kwargs["key"] = BulkDividendKey("tpex", 113)
    if change == "year":
        kwargs["key"] = BulkDividendKey("twse", 114)
    if change == "code":
        monkeypatch.setattr(module, "_BULK_PARSER_SCOPE_SHA256", "new loaded parser implementation")
    if change == "dependency":
        monkeypatch.setattr(module.bs4, "__version__", "new parser dependency")
    assert module._parse_mops_bulk_dividends_cached(body, **kwargs) == []
    assert calls == [1, 1]


def test_bulk_cache_is_not_invalidated_by_downloader_only_changes_but_fences_helpers(tmp_path, monkeypatch):
    module = entitlement_downloader
    parser = module.parse_mops_bulk_dividends
    baseline = module._bulk_parser_scope_sha256(parser)
    assert baseline and baseline == module._BULK_PARSER_SCOPE_SHA256
    key = BulkDividendKey("twse", 113)
    body = "<html>查無資料</html>".encode()
    identity = module._bulk_parse_cache_identity(body, key)
    monkeypatch.setattr(module, "_LOADED_MODULE_SHA256", "changed transport or scheduling code")
    assert module._bulk_parse_cache_identity(body, key) == identity
    exec("def _strict_bulk_number(value, *, field, key):\n    return 42.0", module.__dict__, replacement := {})
    monkeypatch.setattr(module, "_strict_bulk_number", replacement["_strict_bulk_number"])
    assert module._bulk_parser_scope_sha256(parser) not in {None, baseline}
    monkeypatch.setattr(module, "_strict_bulk_number", object())
    assert module._bulk_parser_scope_sha256(parser) is None
    monkeypatch.setattr(module, "_BULK_PARSER_SCOPE_SHA256", None)
    assert module._bulk_parse_cache_identity(body, key)["loaded_module_sha256"] == "changed transport or scheduling code"


@pytest.mark.parametrize("damage", ["payload", "receipt", "schema", "rows", "identity",
                                   "parquet", "missing", "symlink", "fifo", "oversized"])
def test_bulk_parse_cache_corruption_is_a_parse_not_a_false_empty_hit(tmp_path, monkeypatch, damage):
    module = entitlement_downloader
    calls = []
    row = {"date": date(2024, 7, 3), "symbol": "2330"}
    monkeypatch.setattr(module, "parse_mops_bulk_dividends", lambda *_a, **_k: calls.append(1) or [row])
    kwargs = dict(key=BulkDividendKey("twse", 113), cache_root=tmp_path)
    assert module._parse_mops_bulk_dividends_cached(b"source", **kwargs) == [row]
    payload = next(tmp_path.glob("*.parquet"))
    receipt = next(tmp_path.glob("*.json"))
    if damage == "payload":
        payload.write_bytes(b"partial")
    elif damage == "receipt":
        receipt.write_bytes(b"[]")
    elif damage in {"schema", "rows", "identity", "parquet"}:
        info = json.loads(receipt.read_bytes())
        if damage == "schema":
            info["schema"] = []
        elif damage == "rows":
            info["rows"] = 999
        elif damage == "identity":
            info["identity"]["loaded_module_sha256"] = "old code"
        else:
            payload.write_bytes(b"not a parquet file")
            info["bytes"] = source_stat(payload).st_size
            info["sha256"] = hashlib.sha256(payload.read_bytes()).hexdigest()
        receipt.write_text(json.dumps(info))
    elif damage == "oversized":
        monkeypatch.setattr(module, "_BULK_PARSE_CACHE_MAX_BYTES", 1)
    else:
        original = payload.read_bytes()
        payload.unlink()
        if damage == "symlink":
            target = tmp_path / "unchanged.target"
            target.write_bytes(original)
            payload.symlink_to(target)
        elif damage == "fifo":
            os.mkfifo(payload)
    assert module._parse_mops_bulk_dividends_cached(b"source", **kwargs) == [row]
    assert calls == [1, 1]
    if damage == "symlink":
        assert target.read_bytes() == original


def test_bulk_parse_cache_failure_and_unwritable_cache_do_not_change_source_result(tmp_path, monkeypatch):
    module = entitlement_downloader
    kwargs = dict(key=BulkDividendKey("twse", 113), cache_root=tmp_path)
    for content in (b"\xff", b"Overrun - Too many query requests", b"<html>unknown</html>"):
        with pytest.raises(ValueError):
            module._parse_mops_bulk_dividends_cached(content, **kwargs)
    assert list(tmp_path.iterdir()) == []
    monkeypatch.setattr(module, "atomic_write_bytes", lambda *_a, **_k: (_ for _ in ()).throw(PermissionError()))
    assert module._parse_mops_bulk_dividends_cached("<html>查無資料</html>".encode(), **kwargs) == []


def test_bulk_parse_cache_receipt_replacement_during_read_forces_reparse(tmp_path, monkeypatch):
    module = entitlement_downloader
    calls = []
    monkeypatch.setattr(module, "parse_mops_bulk_dividends", lambda *_a, **_k: calls.append(1) or [])
    kwargs = dict(key=BulkDividendKey("twse", 113), cache_root=tmp_path)
    module._parse_mops_bulk_dividends_cached(b"source", **kwargs)
    original = module._read_regular_cache_bytes
    reads = []
    def replaced(path, **options):
        content = original(path, **options)
        if path.suffix == ".json":
            reads.append(1)
            if len(reads) == 2:
                return b"replacement"
        return content
    monkeypatch.setattr(module, "_read_regular_cache_bytes", replaced)
    assert module._parse_mops_bulk_dividends_cached(b"source", **kwargs) == []
    assert calls == [1, 1]


def test_bulk_fetch_keeps_original_request_receipt_when_parse_cache_hits(tmp_path, monkeypatch):
    module = entitlement_downloader
    requests, parses = [], []
    monkeypatch.setattr(module, "_cached_or_post", lambda *_a, **_k: requests.append(1) or b"body")
    monkeypatch.setattr(module, "parse_mops_bulk_dividends", lambda *_a, **_k: parses.append(1) or [])
    raw = tmp_path / "raw/tw_corporate_action_entitlements"
    args = Namespace(mode="daily", end_date="2026-10-15", timeout=1, retries=0)
    for _ in range(2):
        assert module._fetch_bulk_dividends(raw, BulkDividendKey("twse", 113), args) == []
    assert requests == [1, 1] and parses == [1]


def test_bulk_parse_benchmark_rejects_changes_to_other_existing_functions():
    from scripts.benchmark_corporate_action_bulk_cache import validate_source_pair
    reference = "def parse_mops_bulk_dividends():\n return 1\ndef _fetch_bulk_dividends():\n return 1\n"
    candidate = reference.replace("def _fetch_bulk_dividends():\n return 1", "def _fetch_bulk_dividends():\n return 2")
    validate_source_pair(reference, candidate)
    with pytest.raises(ValueError, match="unrelated parser/workflow change"):
        validate_source_pair(reference, candidate.replace("return 1", "return 3"))


def test_stock_delivery_progress_reports_elapsed_rate_and_eta(capsys) -> None:
    entitlement_downloader._print_stock_delivery_progress(
        "listings", 100, 200, 2, 10.0
    )
    assert capsys.readouterr().out == (
        "[corporate-action] stock delivery listings 100/200 "
        "failures=2 elapsed=10.0s rate=10.00/s eta=10.0s\n"
    )


def test_stock_delivery_progress_handles_zero_elapsed(capsys) -> None:
    entitlement_downloader._print_stock_delivery_progress(
        "details", 0, 0, 0, 0.0
    )
    assert "rate=0.00/s eta=unknown" in capsys.readouterr().out


def test_delivery_disclosures_do_not_query_unobservable_future_year(monkeypatch, tmp_path):
    from datetime import datetime
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat("2026-10-08T14:30:00+08:00")
    monkeypatch.setattr(entitlement_downloader, "datetime", Clock)
    keys = []
    monkeypatch.setattr(entitlement_downloader, "_fetch_stock_delivery_listing_with_market_fallback", lambda _r,key,_a: keys.append(key) or [])
    rows = [{"market":"twse","symbol":"2330","date":date(year,9,1),"stock_dividend_ratio":0.1,"stock_terms_complete":True,"subscription_ratio":0.0} for year in (2025,2026)]
    result, failures, counts, limited = entitlement_downloader._attach_exact_stock_delivery_dates(rows,raw_root=tmp_path,args=Namespace(max_list_requests=0,max_detail_requests=0),workers=1)
    assert {key.roc_year for key in keys} == {114,115}
    assert counts["stock_delivery_disclosure_through_year"] == 2026
    assert all(row["stock_delivery_date"] is None for row in result)
    assert not failures and not limited


def test_entitlement_commit_fence_rejects_reference_or_universe_mutation(monkeypatch, tmp_path):
    reference = tmp_path / "reference.parquet"
    universe = tmp_path / "universe.csv"
    reference.write_bytes(b"reference-v1")
    universe.write_bytes(b"universe-v1")
    ref_receipt = entitlement_downloader._file_receipt(reference)
    uni_receipt = entitlement_downloader._file_receipt(universe)
    monkeypatch.setattr(entitlement_downloader,"_verified_reference_receipt",entitlement_downloader._file_receipt)
    check = entitlement_downloader._entitlement_input_change_errors
    assert check(ref_receipt,uni_receipt) == []
    reference.write_bytes(b"reference-v2")  # equal byte count still changes SHA
    errors = check(ref_receipt,uni_receipt)
    assert len(errors) == 1 and errors[0]["key"] == "reference"
    assert errors[0]["stage"] == "input_dependency_changed"
    reference.write_bytes(b"reference-v1")
    universe.write_bytes(b"universe-v2")
    errors = check(ref_receipt,uni_receipt)
    assert len(errors) == 1 and errors[0]["key"] == "universe"


@pytest.mark.parametrize("changed_input", ["reference", "universe", None])
def test_collector_preserves_accepted_output_if_input_changes_during_build(
    monkeypatch, tmp_path, changed_input,
):
    module = entitlement_downloader
    reference_path = tmp_path / "reference.parquet"
    universe_path = tmp_path / "universe.csv"
    reference_path.write_bytes(b"reference-v1")
    universe_path.write_bytes(b"universe-v1")
    reference = pl.DataFrame({
        "date": [date(2026, 10, 8)], "symbol": ["2330"],
        "market": ["twse"], "event_type": ["息"], "reference_price": [990.0],
    })
    universe = pl.DataFrame({
        "symbol": ["2330"], "security_type": ["stock"], "universe_market": ["twse"],
    })
    reference_receipt = module._file_receipt(reference_path)
    universe_receipt = module._file_receipt(universe_path)
    output = tmp_path / "tw_corporate_action_entitlements.parquet"
    summary_path = output.with_suffix(".summary.json")
    pl.DataFrame({"accepted_generation": [1]}).write_parquet(output)
    summary_path.write_text('{"accepted_generation": 1}')
    before = (output.read_bytes(), summary_path.read_bytes())
    monkeypatch.setattr(module, "_configure_tw_public_rate_limiter", lambda _: 0.0)
    monkeypatch.setattr(module, "_verified_reference_receipt", module._file_receipt)
    monkeypatch.setattr(module, "_load_reference", lambda _: (
        reference, universe, reference_receipt, universe_receipt,
    ))
    monkeypatch.setattr(module, "_requested_bulk_dividend_keys", lambda **_: [])
    monkeypatch.setattr(module, "_recover_retained_bulk_rows", lambda *_, **__: [])
    def finish_source_stage(rows, **_):
        if changed_input is not None:
            target = reference_path if changed_input == "reference" else universe_path
            target.write_bytes(target.read_bytes().replace(b"v1", b"v2"))
        return rows, [], {}, False
    monkeypatch.setattr(module, "_attach_exact_stock_delivery_dates", finish_source_stage)
    args = Namespace(
        output_dir=tmp_path, request_interval=0.0, start_date="2026-10-08",
        end_date="2026-10-08", max_list_requests=0, max_detail_requests=0,
        workers=1, retained_source_dir=[], mode="history",
    )
    if changed_input is not None:
        with pytest.raises(SystemExit) as caught:
            module._run(args)
        assert caught.value.code == 2
        assert (output.read_bytes(), summary_path.read_bytes()) == before
        attempt = json.loads(output.with_suffix(".attempt.summary.json").read_text())
        assert not attempt["coverage_complete"]
        assert attempt["failure_count"] == 1
        assert attempt["failures"][0]["key"] == changed_input
        assert attempt["failures"][0]["stage"] == "input_dependency_changed"
        assert attempt["output_receipt"] is None
    else:
        module._run(args)
        accepted = json.loads(summary_path.read_text())
        assert accepted["coverage_complete"] and accepted["failure_count"] == 0
        assert accepted["reference_receipt"] == reference_receipt
        assert pl.read_parquet(output)["handling"].to_list() == ["avoid"]


def test_stock_delivery_stage_timing_keeps_exact_event(monkeypatch, tmp_path) -> None:
    detail_key = StockDeliveryDetailKey(
        market="twse",
        symbol="2330",
        roc_year=115,
        announcement_date=date(2026, 9, 1),
        sequence=1,
        subject="股票發放公告",
    )
    monkeypatch.setattr(
        entitlement_downloader,
        "_fetch_stock_delivery_listing_with_market_fallback",
        lambda _root, _key, _args: [detail_key],
    )
    monkeypatch.setattr(
        entitlement_downloader,
        "_fetch_stock_delivery_detail",
        lambda _root, _key, _args: {
            "key": detail_key,
            "record_date": date(2026, 9, 2),
            "stock_ratio": 0.1,
            "issue_shares": 1000,
            "delivery_date": date(2026, 9, 20),
        },
    )
    rows, failures, counts, limited = (
        entitlement_downloader._attach_exact_stock_delivery_dates(
            [{
                "market": "twse", "symbol": "2330", "date": date(2026, 9, 10),
                "record_date": date(2026, 9, 2), "stock_dividend_ratio": 0.1,
                "stock_terms_complete": True, "subscription_ratio": 0.0,
            }],
            raw_root=tmp_path,
            args=Namespace(max_list_requests=0, max_detail_requests=0),
            workers=1,
        )
    )
    assert not failures and not limited
    assert rows[0]["stock_delivery_date"] == date(2026, 9, 20)
    assert counts["resolved_stock_delivery_events"] == 1
    assert counts["stock_delivery_listing_elapsed_seconds"] >= 0
    assert counts["stock_delivery_detail_elapsed_seconds"] >= 0


@pytest.mark.parametrize("condition", ["matching", "changed_title", "tampered_prior", "not_currently_observed", "http_denied"])
def test_prior_year_detail_recovers_transport_only_with_verified_original_and_current_listing(tmp_path, monkeypatch, condition):
    module = entitlement_downloader
    raw = tmp_path / "raw/tw_corporate_action_entitlements"
    prior = Namespace(output_dir=tmp_path, mode="daily", end_date="2026-11-27")
    args = Namespace(output_dir=tmp_path, mode="daily", end_date="2026-11-30", timeout=2, retries=0)
    key = StockDeliveryDetailKey("twse", "2330", 114, date(2025, 9, 1), 1, "發行新股公告")
    listing = ListingKey(key.market, key.symbol, key.roc_year)
    list_body = ('<table><tr><td>發行新股公告</td><td><input onclick=\'DATE1.value="20250901";'
                 'SKEY.value="1"\'></td></tr></table>').encode()
    body = "<html><body>2330 公告發行新股1,000股。</body></html>".encode()
    old_list = module._stock_delivery_list_slot(raw, listing, prior)
    current_list = module._stock_delivery_list_slot(raw, listing, args)
    old_detail = raw / "stock_delivery_details/twse-2330-20250901-1-asof-20261127-v4.html"

    def register(path, data, content):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        module._record_raw_receipt_request(path, url=module.MOPS_STOCK_DELIVERY_URL, data=data, content=content)

    module._reset_raw_receipt_requests()
    register(old_list, module._stock_delivery_list_request(listing), list_body)
    register(old_detail, module._stock_delivery_detail_request(key), body)
    receipt = module._write_content_addressed_receipt_manifest(output_dir=tmp_path, raw_root=raw)
    (tmp_path / "tw_corporate_action_entitlements.summary.json").write_text(json.dumps({
        "coverage_complete": True, "baseline_established": True, "failure_count": 0,
        "coverage_end": prior.end_date, "raw_receipt_manifest": receipt}))
    retained = module._accepted_stock_delivery_manifest(raw, args)
    assert retained is not None

    module._reset_raw_receipt_requests()
    if condition != "not_currently_observed":
        current_body = list_body.replace("公告".encode(), "更正公告".encode()) if condition == "changed_title" else list_body
        register(current_list, module._stock_delivery_list_request(listing), current_body)
    if condition == "tampered_prior":
        old_detail.write_bytes(body + b"tampered")
    exc = module.requests.HTTPError("denied") if condition == "http_denied" else module.requests.Timeout("timed out")
    monkeypatch.setattr(module, "_cached_or_post", lambda *_a, **_kw: (_ for _ in ()).throw(exc))
    try:
        if condition == "matching":
            out = module._fetch_stock_delivery_detail(raw, key, args, retained=retained)
            assert out["issue_shares"] == 1000 and out["retained_official_detail_as_of"] == prior.end_date
            assert old_detail in module._RAW_RECEIPT_REQUESTS
            assert not (raw / "stock_delivery_details/twse-2330-20250901-1-asof-20261130-v4.html").exists()
        else:
            with pytest.raises(type(exc)):
                module._fetch_stock_delivery_detail(raw, key, args, retained=retained)
            assert old_detail not in module._RAW_RECEIPT_REQUESTS
    finally:
        module._reset_raw_receipt_requests()


def test_tpex_etf_exact_distribution_not_price_adjustment():
    raw = [{"stockNo": "00755B", "divDate": "115年02月26日", "inDate": "115年03月25日",
            "amount": "0.421", "year": "115", "inBaseDate": "115年03月07日"}]
    rows = parse_etf_distributions(json.dumps(raw).encode(), key=BulkDividendKey("tpex", 115))
    assert rows[0]["cash_dividend_per_share"] == .421
    assert rows[0]["cash_payment_date"] == date(2026, 3, 25)
    assert rows[0]["announcement_date"] is None  # no fabricated publication date


def test_twse_etf_html_source_schema():
    cells = ["00943", "ETF", "115年03月17日", "115年03月23日", "115年04月10日", "0.19", "details", "115"]
    html = ('<table id="myTable"><thead><tr><th>收益分配發放日</th></tr></thead><tbody><tr>'
            + ''.join(f'<td>{v}</td>' for v in cells) + '</tr></tbody></table>')
    row = parse_etf_distributions(html.encode(), key=BulkDividendKey("twse", 115))[0]
    assert row["cash_dividend_per_share"] == .19
    assert row["date"] == date(2026, 3, 17)


@pytest.mark.parametrize("trigger,switched", [
    ("read_timeout", True), ("maintenance", True), ("access_denied", False), ("wrong_year", False),
])
def test_twse_etf_alternate_has_separate_exact_request_and_does_not_evade_denial(tmp_path, monkeypatch, trigger, switched):
    from types import SimpleNamespace

    module = entitlement_downloader
    key = BulkDividendKey("twse", 115)
    args = Namespace(mode="daily", output_dir=tmp_path, end_date="2026-11-30", timeout=2, retries=5)
    raw = tmp_path / "raw/tw_corporate_action_entitlements"
    cells = ["00943", "ETF", "115年03月17日", "115年03月23日", "115年04月10日", "0.19", "details", "115"]
    body = ('<html><table id="myTable"><thead><tr><th>收益分配發放日</th></tr></thead><tbody><tr>'
            + ''.join(f'<td>{v}</td>' for v in cells) + '</tr></tbody></table></html>').encode()
    calls = []

    def get(url, *, params, verify, **kwargs):
        calls.append((url, params, verify))
        response = body
        if url == module.TWSE_ETF_DIVIDEND_URL:
            if trigger == "read_timeout":
                raise module.requests.ReadTimeout("slow origin")
            if trigger == "maintenance":
                response = "<html><title>網站維護中</title></html>".encode()
            if trigger == "access_denied":
                response = b"<html><body>For security reasons, this page can not be accessed"
            if trigger == "wrong_year":
                response = body.replace(b"<td>115</td>", b"<td>114</td>")
        return SimpleNamespace(status_code=200, content=response, close=lambda: None, raise_for_status=lambda: None)

    monkeypatch.setattr(module, "_http_session", lambda: SimpleNamespace(get=get))
    monkeypatch.setattr(module, "_global_tw_public_rate_limiter", lambda: SimpleNamespace(wait=lambda: None, defer=lambda _: None))
    module._reset_raw_receipt_requests()
    try:
        if switched:
            rows = module._fetch_etf_distributions(raw, key, args)
            assert rows[0]["source_url"] == module.TWSE_ETF_DIVIDEND_ALTERNATE
            ((path, receipt),) = module._RAW_RECEIPT_REQUESTS.items()
            assert "-alternate-etf-" in path.name
            assert receipt["request"]["url"] == module.TWSE_ETF_DIVIDEND_ALTERNATE
            assert receipt["response_sha256"] == hashlib.sha256(body).hexdigest()
            assert len(calls) == 2
        else:
            with pytest.raises((RuntimeError, ValueError)):
                module._fetch_etf_distributions(raw, key, args)
            assert len(calls) == 1 and not module._RAW_RECEIPT_REQUESTS
        assert all(params == {"stkNo": "", "startDate": "2026", "endDate": "2026"} and verify is True
                   for _, params, verify in calls)
    finally:
        module._reset_raw_receipt_requests()


def test_twse_etf_alternate_wont_adopt_redirected_body(tmp_path, monkeypatch):
    from types import SimpleNamespace

    module = entitlement_downloader
    closed = []
    def get(_url, *, allow_redirects, verify, **kwargs):
        assert allow_redirects is False and verify is True
        return SimpleNamespace(status_code=302, raise_for_status=lambda: None, close=lambda: closed.append(True))

    monkeypatch.setattr(module, "_http_session", lambda: SimpleNamespace(get=get))
    monkeypatch.setattr(module, "_global_tw_public_rate_limiter", lambda: SimpleNamespace(wait=lambda: None))
    dst = tmp_path / "bad.html"
    with pytest.raises(ValueError, match="unexpected status/redirect"):
        module._cached_or_post(dst, url=module.TWSE_ETF_DIVIDEND_ALTERNATE,
            data={}, timeout=2, retries=0, method="GET")
    assert closed and not dst.exists()


@pytest.mark.parametrize("case,expected", [
    ("same", "verified"), ("stale", "pending_existing_owner"), ("amount_conflict", "coverage_or_value_conflict"),
    ("missing", "coverage_or_value_conflict"), ("unmatched", "coverage_or_value_conflict"),
    ("missing_official", "official_reference_gap"), ("unproven_check", "pending_existing_owner"),
    ("unproven_completion", "invalid_native_observation"),
])
def test_finlab_etf_corroboration_requires_postclose_native_clock_and_exact_coverage(tmp_path, monkeypatch, case, expected):
    from datetime import datetime
    from types import SimpleNamespace

    from downloader import tw_etf_finlab_corroboration as witness
    from stockagent.data import partitioned_parquet

    source = tmp_path / "native-manifest.json"
    source.write_bytes(b"verified native fixture")
    day = date(2026, 11, 30)
    row = dict(date=date(2026, 11, 20), symbol="0050", market="twse", source_disclosure_year=115,
               record_date=date(2026, 11, 26), cash_payment_date=date(2026, 12, 8), cash_dividend_per_share=2.1)
    key = (row["date"], row["symbol"])
    raw = dict(zip(witness.COLUMNS, ("0050", row["date"], 2026, row["record_date"], row["cash_payment_date"], 2.1)))
    items = [] if case == "missing" else [raw]
    if case == "unmatched":
        items.append(raw | {"symbol": "0055"})
    if case == "amount_conflict":
        raw[witness.COLUMNS[-1]] = 2.11
    receipt = {"source_checked_at_utc": f"2026-11-30T{'02:00:00' if case == 'stale' else '06:00:00'}+00:00",
               "source_check_mode": "owner_cache" if case == "unproven_check" else "upstream_incremental",
               "acquisition_completed_at_utc": "2026-11-30T12:00:01+00:00" if case == "unproven_completion" else "2026-11-30T06:00:01+00:00",
               "last_check_result": "unchanged", "sha256": hashlib.sha256(source.read_bytes()).hexdigest()}
    monkeypatch.setattr(witness, "read_receipt_bound_source", lambda *a: (source, receipt))
    monkeypatch.setattr(partitioned_parquet, "read_table", lambda *a, **k: SimpleNamespace(to_pylist=lambda: items))
    requests = []
    monkeypatch.setattr(witness, "_request_fresh_check", lambda *a, **k: requests.append(k) or {"status": "pending_existing_owner"})
    result = witness.corroborate_twse_etf_terms(tmp_path, start=day.replace(month=1, day=1), target=day,
        exchange_rows=[] if case == "missing_official" else [row], required_twse_cash={key},
        now=datetime.fromisoformat("2026-11-30T10:00:00+00:00"))
    assert result["status"] == expected
    assert bool(requests) == (case in {"stale", "unproven_check"})
    if case == "same":
        assert result["uses_only_retained_public_values"] and not result["claim_historical_pit"]


@pytest.mark.parametrize("field,value", [("year", "114"), ("amount", "0.1~0.2"),
                                         ("amount", "-1"), ("inDate", "115年01月01日")])
def test_etf_invalid_or_wrong_period_terms_fail_closed(field, value):
    raw = dict(stockNo="00755B", divDate="115年02月26日", inDate="115年03月25日", amount=".421", year="115")
    raw["amount"] = "0.421"
    raw[field] = value
    with pytest.raises(ValueError):
        parse_etf_distributions(json.dumps([raw]).encode(), key=BulkDividendKey("tpex", 115))


def test_etf_unannounced_amount_remains_unknown_and_conflicts_are_rejected():
    raw = dict(stockNo="00755B", divDate="115年02月26日", inDate="115年03月25日", amount="", year="115")
    key = BulkDividendKey("tpex", 115)
    assert parse_etf_distributions(json.dumps([raw]).encode(), key=key)[0]["cash_dividend_per_share"] is None
    for rows in ([raw, raw | {"amount": "0.421"}], [raw | {"amount": "0.421"}, raw]):
        assert parse_etf_distributions(json.dumps(rows).encode(), key=key)[0]["cash_dividend_per_share"] == .421
    with pytest.raises(ValueError, match="conflicting"):
        parse_etf_distributions(json.dumps([raw | {"amount": "0.42"}, raw | {"amount": "0.421"}]).encode(), key=key)


def test_etf_malformed_preliminary_date_remains_unknown_and_audited():
    raw = dict(stockNo="00764B", divDate="190年06月16日", inDate="109年07月14日", amount="", year="109")
    row = parse_etf_distributions(json.dumps([raw]).encode(), key=BulkDividendKey("tpex", 109))[0]
    assert row["date"] == date(2101, 6, 16)  # never guess a corrected date
    assert row["cash_payment_date"] is None
    assert row["source_issue"] == "preliminary_payment_precedes_exdate"


def test_etf_cross_year_final_over_preliminary_and_later_final_revision():
    raw = dict(stockNo="0080", divDate="103年12月12日", inDate="104年01月02日", amount="5.8245", year="103")
    old = parse_etf_distributions(json.dumps([raw]).encode(), key=BulkDividendKey("tpex", 103))[0]
    new = old | {"source_disclosure_year": 104, "cash_dividend_per_share": 6.147}
    for rows in ([old, new], [new, old]):
        assert _collapse_etf_event_rows(rows) == [new]
    assert _collapse_etf_event_rows([new, new | {"source_disclosure_year": 105, "cash_dividend_per_share": None}]) == [new]


def test_closed_etf_reuse_only_admits_complete_same_request_and_fenced_original(tmp_path, monkeypatch):
    module = entitlement_downloader
    root = tmp_path / "raw/tw_corporate_action_entitlements"
    folder = root / "etf_distributions"
    folder.mkdir(parents=True)
    args = Namespace(mode="daily", output_dir=tmp_path, end_date="2026-11-30", timeout=2, retries=0)
    body = json.dumps([{"stockNo": "0080", "divDate": "113年12月12日", "inDate": "114年01月02日",
                        "amount": "5.8245", "year": "113"}]).encode()
    closed, prior, current, too_early = [BulkDividendKey("tpex", year) for year in (113, 114, 115, 112)]
    cases = {closed: "2026-11-27", prior: "2026-11-27", current: "2026-11-27", too_early: "2023-03-01"}
    module._reset_raw_receipt_requests()
    stored = {}
    for key, observed in cases.items():
        path = folder / f"tpex-{key.roc_year + 1911}-asof-{observed}-etf-v1.html"
        path.write_bytes(body)
        stored[key] = path
        url, data, method = module._etf_request(key)
        module._record_raw_receipt_request(path, url=url, data=data, content=body, method=method)
    receipt = module._write_content_addressed_receipt_manifest(output_dir=tmp_path, raw_root=root)
    module._reset_raw_receipt_requests()
    status = {"coverage_complete": True, "baseline_established": True, "failure_count": 0,
              "coverage_end": "2026-11-27", "raw_receipt_manifest": receipt}
    summary = tmp_path / "tw_corporate_action_entitlements.summary.json"
    summary.write_text(json.dumps(status))
    retained = module._accepted_closed_etf_receipts(root, args, list(cases))
    assert set(retained) == {closed}
    assert module._accepted_closed_etf_receipts(root, Namespace(**(vars(args) | {"mode": "repair"})), list(cases)) == {}
    downloads = []
    monkeypatch.setattr(module, "_cached_or_post", lambda path, **_: downloads.append(path) or body)
    assert module._fetch_etf_distributions(root, closed, args, retained=retained[closed])[0]["cash_dividend_per_share"] == 5.8245
    assert downloads == [] and stored[closed] in module._RAW_RECEIPT_REQUESTS
    module._reset_raw_receipt_requests()
    stored[closed].write_bytes(body + b"tampered")
    module._fetch_etf_distributions(root, closed, args, retained=retained[closed])
    assert len(downloads) == 1 and "asof-2026-11-30" in downloads[0].name
    assert not module._RAW_RECEIPT_REQUESTS
    summary.write_text(json.dumps(status | {"coverage_complete": False}))
    assert not module._accepted_closed_etf_receipts(root, args, list(cases))


def test_manifest_focused_scan_preserves_escaped_and_legacy_paths():
    expected = {"path": "raw/a/bulk_dividends/twse.html", "request": {}}
    unrelated = {"path": "raw/a/stock_delivery_lists/tpex.html", "description": "/bulk_dividends/"}
    rows = b'\n'.join((json.dumps(unrelated, sort_keys=True, separators=(",", ":")).encode(),
                      json.dumps(expected).encode(),
                      json.dumps(expected, sort_keys=True, separators=(",", ":")).replace('/', r'\/').encode()))
    assert list(entitlement_downloader._manifest_response_rows(rows, "bulk_dividends")) == [expected, expected]


def test_only_same_date_and_input_receipt_can_prioritize_previous_exact_gaps(tmp_path):
    module = entitlement_downloader
    early, missing, late = (ListingKey("twse", code, 114) for code in ("2330", "2493", "2603"))
    keys = [early, missing, late]
    args = Namespace(mode="daily", end_date="2026-11-30", output_dir=tmp_path)
    ref, universe = {"sha256": "reference input", "lineage": [2]}, {"sha256": "approved roster"}
    attempt = {"coverage_end": "2026-11-30", "coverage_complete": False,
               "reference_receipt": ref, "universe_receipt": universe,
               "failures": [{"stage": "stock_delivery_listing", "key": repr(missing)},
                            {"stage": "stock_delivery_listing", "key": "not a current requested identity"},
                            {"stage": "unrecognized_stage", "key": repr(late)}]}
    path = tmp_path / "tw_corporate_action_entitlements.attempt.summary.json"
    path.write_text(json.dumps(attempt))
    result = module._prior_failure_work_order(args, ref, universe)
    assert set(result) == {"stock_delivery_listing"}
    assert module._order_missing_first(keys, "stock_delivery_listing", result) == [missing, early, late]
    assert module._order_missing_first(keys, "stock_delivery_detail", result) == keys
    assert module._prior_failure_work_order(args, ref | {"lineage": [3]}, universe) == {}
    args.end_date = "2026-12-01"
    assert module._prior_failure_work_order(args, ref, universe) == {}


def test_disappeared_bulk_event_requires_verified_retained_receipt(tmp_path, monkeypatch):
    from downloader import download_tw_corporate_action_entitlements as module
    root = tmp_path / "raw/tw_corporate_action_entitlements"
    raw = root / "bulk_dividends/tpex-115-asof-20260819-v3.html"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"historical official response")
    module._reset_raw_receipt_requests()
    module._record_raw_receipt_request(raw, url=module.MOPS_BULK_DIVIDEND_URL,
                                      data={"year": "115", "TYPEK": "otc"}, content=raw.read_bytes())
    module._write_content_addressed_receipt_manifest(output_dir=tmp_path, raw_root=root)
    module._reset_raw_receipt_requests()
    row = {"date": date(2026, 6, 17), "symbol": "5371"}
    monkeypatch.setattr(module, "parse_mops_bulk_dividends", lambda *_a, **_k: [row])
    monkeypatch.setattr(module, "_collapse_bulk_event_rows", lambda rows: rows)
    kwargs = dict(output_dir=tmp_path, missing={(row["date"], row["symbol"])}, end=date(2026, 9, 9))
    assert _recover_retained_bulk_rows(root, **kwargs) == [row]
    module._reset_raw_receipt_requests()
    target = tmp_path / "isolated"
    assert _recover_retained_bulk_rows(root, target_output_dir=target, **kwargs) == [row]
    copied = target / raw.relative_to(tmp_path)
    assert copied.read_bytes() == raw.read_bytes()
    proof = module._write_content_addressed_receipt_manifest(
        output_dir=target, raw_root=target / "raw/tw_corporate_action_entitlements")
    assert proof["entries"] == 1
    module._reset_raw_receipt_requests()
    raw.write_bytes(b"tampered")
    with pytest.raises(ValueError, match="receipt changed"):
        _recover_retained_bulk_rows(root, **kwargs)


def test_retained_recovery_skips_only_verifiably_rejected_receipt_revisions(tmp_path, monkeypatch):
    module = entitlement_downloader
    root = tmp_path / "raw/tw_corporate_action_entitlements"
    pinned = root / "bulk_dividends/twse-114-asof-20261127-v4.html"
    slot = pinned.with_name("twse-114-asof-20261130-v4.html")
    slot.parent.mkdir(parents=True)
    prior = b"<html><body>prior issuer event</body></html>"
    bad = b"<html><body><table><tr><td>unclosed source"
    valid = b"<html><body>current source</body></html>"
    request = dict(url=module.MOPS_BULK_DIVIDEND_URL, data={"year": "114", "TYPEK": "sii"})

    def register(path, body):
        path.write_bytes(body)
        module._record_raw_receipt_request(path, content=body, **request)

    module._reset_raw_receipt_requests()
    register(pinned, prior)
    register(slot, bad)
    module._write_content_addressed_receipt_manifest(output_dir=tmp_path, raw_root=root)
    module._reset_raw_receipt_requests()
    event = {"date": date(2025, 7, 1), "symbol": "2330"}
    def parse(body, **kwargs):
        assert body == prior
        return [event]
    monkeypatch.setattr(module, "_parse_mops_bulk_dividends_cached", parse)
    monkeypatch.setattr(module, "_collapse_bulk_event_rows", lambda rows: rows)
    kwargs = dict(output_dir=tmp_path, missing={(event["date"], event["symbol"])}, end=date(2026, 11, 30))
    assert module._recover_retained_bulk_rows(root, **kwargs) == [event]

    module._reset_raw_receipt_requests()
    module._retain_rejected_source_response(slot, bad)
    register(slot, valid)
    module._write_content_addressed_receipt_manifest(output_dir=tmp_path, raw_root=root)
    assert module._recover_retained_bulk_rows(root, **kwargs) == [event]

    archived = slot.parent / "rejected" / f"{hashlib.sha256(bad).hexdigest()}.response"
    archived.write_bytes(bad + b"changed")
    module._reset_raw_receipt_requests()
    module._record_raw_receipt_request(slot, content=valid, **request)
    with pytest.raises(ValueError, match="receipt changed"):
        module._recover_retained_bulk_rows(root, **kwargs)
    module._reset_raw_receipt_requests()


def test_mops_http_200_throttle_body_is_not_an_official_receipt() -> None:
    assert _mops_throttle_response(
        "Overrun - 查詢過於頻繁,請稍後再試!! Too many query requests".encode(
            "utf-8"
        )
    )
    assert not _mops_throttle_response(b"<html>issuer disclosure</html>")


@pytest.mark.parametrize(("url", "method", "denial", "reason"), [
    ("https://www.twse.com.tw/test", "GET", b"<html>FOR SECURITY REASONS, THIS PAGE CAN NOT BE ACCESSED.</html>", "throttle/access-denial"),
    ("https://www.twse.com.tw/test", "GET", "因為安全性考量，您所執行的頁面無法呈現。".encode("utf-8"), "throttle/access-denial"),
    ("https://www.twse.com.tw/test", "GET", b"Overrun - Too many query requests", "throttle/access-denial"),
    (entitlement_downloader.TWSE_ETF_DIVIDEND_URL, "GET",
     "<!DOCTYPE html><html><title>網站維護中 - 臺灣證券交易所</title><body></body></html>".encode("utf-8"), "maintenance"),
    (entitlement_downloader.MOPS_BULK_DIVIDEND_URL, "POST", b"\r\n<html><body><table><tr><td>6799</td><td", "truncated HTML"),
    (entitlement_downloader.MOPS_BULK_DIVIDEND_URL, "POST", b"<html><body><table><tr><td>6799</td></tr></table>", "truncated HTML"),
])
@pytest.mark.parametrize("cached", [False, True])
def test_http_200_denial_is_never_a_successful_receipt_and_can_recover(tmp_path, monkeypatch, url, method, denial, reason, cached):
    from types import SimpleNamespace
    from downloader import download_tw_corporate_action_entitlements as module

    path = tmp_path / "raw/response.json"
    path.parent.mkdir()
    if cached:
        path.write_bytes(denial)
    calls, registrations = [], []
    body = [denial]

    class Response:
        status_code = 200
        headers = {}

        def raise_for_status(self):
            pass

        def close(self):
            pass

        @property
        def content(self):
            return body[0]

    def get(*args, **kwargs):
        calls.append(1)
        return Response()

    monkeypatch.setattr(module, "_http_session", lambda: SimpleNamespace(**{method.lower(): get}))
    monkeypatch.setattr(module, "_global_tw_public_rate_limiter",
        lambda: SimpleNamespace(wait=lambda: None, defer=lambda _: None))
    monkeypatch.setattr(module, "_record_raw_receipt_request",
        lambda *args, **kwargs: registrations.append(kwargs["content"]))
    kwargs = dict(url=url, data={}, method=method, timeout=1, retries=0)
    with pytest.raises(RuntimeError, match=reason):
        module._cached_or_post(path, **kwargs)
    assert len(calls) == 1 and registrations == []
    rejected = path.parent / "rejected" / f"{hashlib.sha256(denial).hexdigest()}.response"
    assert rejected.read_bytes() == denial
    if cached:
        assert path.read_bytes() == denial  # An unsuccessful retry may not change the original.
    else:
        assert not path_exists(path)
    body[0] = b"<html><title>Official dividend report</title><body><table></table></body></html>\r\n"
    assert module._cached_or_post(path, **kwargs) == body[0]
    assert path.read_bytes() == body[0] and registrations == [body[0]]
    assert len(calls) == 2  # a cached denial did not prevent a later valid retry


def test_response_admission_preserves_normal_html_framing_and_fragments():
    module = entitlement_downloader
    assert module._official_response_problem(b"<table><tr></tr></table>", url=module.MOPS_BULK_DIVIDEND_URL) is None
    assert module._official_response_problem(b"<html><body>fragment", url="https://mops.twse.com.tw/other") is None
    valid = "<HTML><TITLE>配息清單列表</TITLE><BODY>網站維護中由公告另行通知</BODY></HTML>\r\n".encode("utf-8")
    assert module._official_response_problem(valid, url=module.TWSE_ETF_DIVIDEND_URL) is None


def test_only_official_tls_handshake_alert_uses_verified_system_transport(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from downloader import download_tw_public_data as twpub
    module = entitlement_downloader
    url = module.MOPS_STOCK_DELIVERY_URL
    handshake = module.requests.exceptions.SSLError("[SSL: SSLV3_ALERT_HANDSHAKE_FAILURE]")
    assert twpub._mops_handshake_alert(url, handshake)
    assert not twpub._mops_handshake_alert("https://other.example/filing", handshake)
    assert not twpub._mops_handshake_alert(url, module.requests.exceptions.SSLError("CERTIFICATE_VERIFY_FAILED"))
    calls = []
    def reject(*args, **kwargs):
        raise handshake
    def alternate(url, method, **opts):
        calls.append((url, method, opts))
        return SimpleNamespace(status_code=200, content=b"<html><body>disclosure</body></html>",
                               raise_for_status=lambda: None, close=lambda: None)
    limiter_calls = []
    monkeypatch.setattr(module, "_http_session", lambda: SimpleNamespace(post=reject))
    monkeypatch.setattr(module, "_global_tw_public_rate_limiter", lambda: SimpleNamespace(wait=lambda: limiter_calls.append(1)))
    monkeypatch.setattr(module, "_mops_system_tls_response", alternate)
    path = tmp_path / "detail.html"
    form = {"step": "2"}
    module._cached_or_post(path, url=url, data=form, retries=0, timeout=2)
    assert len(limiter_calls) == 2 and len(calls) == 1
    assert calls[0][:2] == (url, "POST") and calls[0][2]["form"] == form and calls[0][2]["verify"] is True
    assert path.read_bytes() == b"<html><body>disclosure</body></html>"


def test_https_retry_rotates_only_the_broken_connection_and_keeps_certificate_verification(tmp_path, monkeypatch):
    from types import SimpleNamespace
    module = entitlement_downloader
    clients, verified, released, turns = [], [], [], []
    valid = b"<html><body>official disclosure</body></html>"

    def connection(owner):
        def post(_url, *, verify, data, **kwargs):
            verified.append((owner, verify, data))
            if owner == "first":
                raise module.requests.exceptions.SSLError("upstream handshake rejected")
            return SimpleNamespace(status_code=200, content=valid, close=lambda: None,
                                   raise_for_status=lambda: None)
        return SimpleNamespace(post=post)

    current = ["first"]
    def connect():
        clients.append(current[0])
        return connection(current[0])
    def release():
        released.append(current[0])
        current[0] = "new"

    monkeypatch.setattr(module, "_http_session", connect)
    monkeypatch.setattr(module, "_discard_http_session", release)
    monkeypatch.setattr(module, "_global_tw_public_rate_limiter", lambda: SimpleNamespace(
        wait=lambda: turns.append("admitted"), defer=lambda delay: turns.append(delay)))
    monkeypatch.setattr(module.time, "sleep", lambda *_: None)
    module._reset_raw_receipt_requests()
    assert module._cached_or_post(tmp_path / "detail.html", url=module.MOPS_STOCK_DELIVERY_URL,
                                  data={"step": "2"}, timeout=2, retries=1) == valid
    assert clients == ["first", "new"] and released == ["first"]
    assert verified == [("first", True, {"step": "2"}), ("new", True, {"step": "2"})]
    assert turns == ["admitted", 1.0, "admitted"]
    module._reset_raw_receipt_requests()


def test_listing_workload_adds_prior_year_only_for_first_quarter() -> None:
    events = pl.DataFrame(
        {
            "market": ["twse", "twse"],
            "symbol": ["2330", "2330"],
            "date": [date(2024, 1, 3), date(2024, 7, 3)],
        }
    )

    assert _requested_listing_keys(events) == [
        ListingKey(market="twse", symbol="2330", roc_year=112),
        ListingKey(market="twse", symbol="2330", roc_year=113),
    ]


def test_parse_mops_bulk_dividend_extracts_exact_cash_terms(monkeypatch) -> None:
    original_soup = entitlement_downloader.BeautifulSoup

    def assert_decoded_markup(markup, *args, **kwargs):
        assert isinstance(markup, str)
        return original_soup(markup, *args, **kwargs)

    monkeypatch.setattr(entitlement_downloader, "BeautifulSoup", assert_decoded_markup)
    cells = [
        "2330",
        "台積電",
        "112年度",
        "113/07/09",
        "",
        "",
        "",
        "10.0",
        "0.5",
        "",
        "113/07/03",
        "113/07/31",
        "0",
        "0",
        "0",
        "5,000,000,000",
        "113/06/20",
        "15:30:00",
        "新台幣10.0000元",
    ]
    html = (
        "<html><table>"
        "<tr><th>公司代號</th><th>現金股利發放日</th></tr>"
        "<tr>"
        + "".join(f"<td>{value}</td>" for value in cells)
        + "</tr></table></html>"
    ).encode("utf-8")

    rows = parse_mops_bulk_dividends(
        html, key=BulkDividendKey(market="twse", roc_year=113)
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["date"] == date(2024, 7, 3)
    assert row["record_date"] == date(2024, 7, 9)
    assert row["cash_dividend_per_share"] == pytest.approx(10.5)
    assert row["cash_payment_date"] == date(2024, 7, 31)
    assert row["stock_dividend_ratio"] == 0.0
    assert row["subscription_ratio"] == 0.0
    assert row["stop_transfer_start"] is None


def test_parse_mops_bulk_dividend_rejects_invalid_utf8() -> None:
    with pytest.raises(UnicodeDecodeError):
        parse_mops_bulk_dividends(
            b"\xff", key=BulkDividendKey(market="tpex", roc_year=115)
        )


def test_mops_stock_dividend_uses_official_par_not_value_as_ratio() -> None:
    cells = [
        "8941",
        "關中",
        "108年度",
        "109/09/02",
        "1.0",
        "0",
        "109/08/27",
        "0",
        "0",
        "",
        "",
        "",
        "0",
        "0",
        "0",
        "27,645,907",
        "109/08/12",
        "08:30:00",
        "新台幣10.0000元",
    ]
    html = (
        "<html><table><tr><th>公司代號</th><th>現金股利發放日</th></tr><tr>"
        + "".join(f"<td>{value}</td>" for value in cells)
        + "</tr></table></html>"
    ).encode("utf-8")

    rows = parse_mops_bulk_dividends(
        html, key=BulkDividendKey(market="tpex", roc_year=109)
    )

    assert len(rows) == 1
    assert rows[0]["date"] == date(2020, 8, 27)
    assert rows[0]["stock_dividend_value_per_share"] == 1.0
    assert rows[0]["stock_par_value"] == 10.0
    assert rows[0]["stock_dividend_ratio"] == pytest.approx(0.1)


def test_mops_t59_stock_issue_and_delivery_are_independent_exact_receipts() -> None:
    listing_html = """
    <html><table>
      <tr><td>109/08/11</td><td>109年分派108年盈餘轉增資發行新股公告</td>
      <td><input onclick='document.fm.DATE1.value="20200811";document.fm.SKEY.value="1";'></td></tr>
      <tr><td>109/10/08</td><td>109年增資發行新股發放暨上櫃買賣日期公告</td>
      <td><input onclick='document.fm.DATE1.value="20201008";document.fm.SKEY.value="1";'></td></tr>
    </table></html>
    """.encode("utf-8")
    listing_key = ListingKey("tpex", "8941", 109)
    keys = parse_mops_stock_delivery_listing(listing_html, key=listing_key)
    assert len(keys) == 2
    assert all(isinstance(key, StockDeliveryDetailKey) for key in keys)

    issue_html = """
    <html>公司代號 8941 公告內容：計發行新股2,764,590股，每股面額新台幣10元。
    按配股基準日股東名簿所載股東持有股數每仟股無償派發100股。
    普通股增資配股基準日：本公司訂於民國109年09月02日。</html>
    """.encode("utf-8")
    delivery_html = """
    <html>公司代號 8941，本次計發行新股2,764,590股。
    本次增資股票訂於109年10月14日(星期三)起發放並上櫃買賣。</html>
    """.encode("utf-8")
    issue = parse_mops_stock_delivery_detail(issue_html, key=keys[0])
    delivery = parse_mops_stock_delivery_detail(delivery_html, key=keys[1])

    assert issue["issue_shares"] == 2_764_590
    assert issue["stock_ratio"] == pytest.approx(0.1)
    assert issue["record_date"] == date(2020, 9, 2)
    assert delivery["issue_shares"] == 2_764_590
    assert delivery["delivery_date"] == date(2020, 10, 14)


def test_mops_t59_stock_ratio_ignores_sentence_dot_before_share_unit() -> None:
    key = StockDeliveryDetailKey(
        market="twse",
        symbol="4306",
        roc_year=103,
        announcement_date=date(2014, 8, 4),
        sequence=1,
        subject="盈餘轉增資發行新股公告",
    )
    content = """
    <html>公司代號 4306，計發行新股46,290,088股。
    普通股增資配股基準日：本公司訂於民國103年08月24日。
    按配股基準日股東名簿所記載持有股份比例每仟股無償配發99.2436.股。
    </html>
    """.encode("utf-8")

    parsed = parse_mops_stock_delivery_detail(content, key=key)

    assert parsed["issue_shares"] == 46_290_088
    assert parsed["stock_ratio"] == pytest.approx(0.0992436)
    assert parsed["record_date"] == date(2014, 8, 24)


@pytest.mark.parametrize(
    ("cells", "expected_cash", "expected_ex_date", "expected_payment"),
    [
        (
            [
                "2330", "台積電", "93年", "94/07/10", "", "",
                "", "", "", "", "", "2.0", "0.25",
                "94/07/04", "94/08/01", "", "", "", "", "",
                "94/06/20", "09:30:00", "新台幣10.0000元",
            ],
            2.25,
            date(2005, 7, 4),
            date(2005, 8, 1),
        ),
        (
            [
                "2330", "台積電", "104年", "105/07/10", "", "",
                "", "3.0", "0.5", "", "105/07/04", "105/08/01",
                "", "", "", "105/06/20", "09:30:00",
                "新台幣10.0000元",
            ],
            3.5,
            date(2016, 7, 4),
            date(2016, 8, 1),
        ),
    ],
)
def test_parse_mops_bulk_dividend_supports_historical_layouts(
    cells: list[str],
    expected_cash: float,
    expected_ex_date: date,
    expected_payment: date,
) -> None:
    html = (
        "<html><table><tr><th>公司代號</th><th>現金股利發放日</th></tr><tr>"
        + "".join(f"<td>{value}</td>" for value in cells)
        + "</tr></table></html>"
    ).encode("utf-8")

    rows = parse_mops_bulk_dividends(
        html, key=BulkDividendKey(market="twse", roc_year=94)
    )

    assert len(rows) == 1
    assert rows[0]["date"] == expected_ex_date
    assert rows[0]["cash_dividend_per_share"] == pytest.approx(expected_cash)
    assert rows[0]["cash_payment_date"] == expected_payment


def test_parse_mops_bulk_dividend_keeps_latest_official_correction() -> None:
    base = [
        "7610", "聯友金屬-創", "112年", "113/07/19", "", "", "",
        "0.1", "", "", "113/07/11", "113/08/08", "", "", "",
        "30,000,000", "113/06/28", "10:20:25", "新台幣10.0000元",
    ]
    corrected = list(base)
    corrected[7] = "0.2"
    corrected[17] = "11:46:40"
    html = (
        "<html><table><tr><th>公司代號</th><th>現金股利發放日</th></tr>"
        + "".join(
            "<tr>" + "".join(f"<td>{value}</td>" for value in row) + "</tr>"
            for row in (base, corrected)
        )
        + "</table></html>"
    ).encode("utf-8")

    rows = parse_mops_bulk_dividends(
        html, key=BulkDividendKey(market="twse", roc_year=113)
    )

    assert len(rows) == 1
    assert rows[0]["cash_dividend_per_share"] == pytest.approx(0.2)


def test_parse_mops_bulk_dividend_ignores_old_preferred_pseudo_symbol() -> None:
    common = [
        "8084", "巨虹", "94年", "95/08/29", "", "", "", "", "", "",
        "0", "0.2", "", "95/08/23", "95/09/20", "", "", "", "", "",
        "95/08/08", "16:13:12", "無面額",
    ]
    preferred = list(common)
    preferred[0] = "8084*"
    preferred[1] = "特別股*"
    html = (
        "<html><table><tr><th>公司代號</th><th>現金股利發放日</th></tr>"
        + "".join(
            "<tr>" + "".join(f"<td>{value}</td>" for value in row) + "</tr>"
            for row in (common, preferred)
        )
        + "</table></html>"
    ).encode("utf-8")

    rows = parse_mops_bulk_dividends(
        html, key=BulkDividendKey(market="tpex", roc_year=95)
    )

    assert len(rows) == 1
    assert rows[0]["symbol"] == "8084"


def test_bulk_cross_year_correction_uses_latest_announcement() -> None:
    original = {
        "date": date(2021, 3, 11),
        "symbol": "3680",
        "market": "tpex",
        "announcement_date": date(2020, 12, 25),
        "record_date": date(2021, 3, 17),
        "cash_dividend_per_share": 1.5,
        "cash_payment_date": date(2021, 4, 9),
        "stock_dividend_ratio": 0.0,
        "subscription_ratio": 0.0,
        "stock_terms_complete": True,
    }
    correction = {
        **original,
        "announcement_date": date(2021, 2, 19),
        "cash_dividend_per_share": 1.36147979,
    }

    rows = _collapse_bulk_event_rows([original, correction])

    assert len(rows) == 1
    assert rows[0]["cash_dividend_per_share"] == pytest.approx(1.36147979)


def test_multiple_action_kinds_on_one_ex_date_fail_closed() -> None:
    cash = {
        "date": date(2010, 7, 1),
        "symbol": "6224",
        "market": "twse",
        "announcement_date": date(2010, 6, 15),
        "record_date": date(2010, 7, 9),
        "cash_dividend_per_share": 2.48643,
        "cash_payment_date": None,
        "stock_dividend_ratio": 0.0,
        "subscription_ratio": 0.0,
        "stock_terms_complete": True,
    }
    subscription = {
        **cash,
        "cash_dividend_per_share": 0.0,
        "subscription_ratio": 0.06196397887,
    }

    rows = _collapse_bulk_event_rows([cash, subscription])

    assert len(rows) == 1
    assert rows[0]["cash_dividend_per_share"] == pytest.approx(2.48643)
    assert rows[0]["subscription_ratio"] > 0.0
    assert rows[0]["stock_terms_complete"] is False


def test_parse_mops_listing_deduplicates_detail_identity() -> None:
    onclick = (
        'DATE1.value="20240620";document.t108sb22_fm1.SEQ_NO.value="1";'
        'document.t108sb22_fm1.COMP.value="2330"'
    )
    content = f"<html><button onclick='{onclick}'>detail</button>{onclick}</html>".encode()

    rows = parse_mops_listing(
        content,
        key=ListingKey(market="twse", symbol="2330", roc_year=113),
    )

    assert rows == [
        DetailKey(
            market="twse",
            symbol="2330",
            announcement_date=date(2024, 6, 20),
            sequence=1,
        )
    ]


def test_parse_mops_detail_extracts_exact_cash_payment_terms() -> None:
    html = """
    <html><body>
      <table>
        <tr><td>公司代號</td><td>2330</td></tr>
        <tr><td>四、股票停止過戶起訖日期：</td><td>113年07月05日至113年07月09日</td></tr>
        <tr><td>（八）權利分派基準日：</td><td>113年07月09日</td></tr>
        <tr><td>除權/除息交易日：</td><td>113年07月03日</td></tr>
        <tr><td>＊現金股利發放日：</td><td>113年07月31日</td></tr>
        <tr><td>※除息--普通股：每壹股配發現金(股利) 10.50000000 元</td></tr>
        <tr><td>※除權--普通股：每壹股配發股票(股利) 0 元</td></tr>
      </table>
    </body></html>
    """.encode("utf-8")
    key = DetailKey(
        market="twse",
        symbol="2330",
        announcement_date=date(2024, 6, 20),
        sequence=1,
    )

    row = parse_mops_detail(html, key=key)

    assert row["date"] == date(2024, 7, 3)
    assert row["record_date"] == date(2024, 7, 9)
    assert row["stop_transfer_start"] == date(2024, 7, 5)
    assert row["stop_transfer_end"] == date(2024, 7, 9)
    assert row["cash_dividend_per_share"] == pytest.approx(10.5)
    assert row["cash_payment_date"] == date(2024, 7, 31)
    assert row["stock_dividend_ratio"] == 0.0
    assert row["subscription_ratio"] == 0.0
    assert row["stock_terms_complete"] is True


def test_parse_mops_detail_keeps_missing_payment_date_for_avoidance() -> None:
    html = """
    <html><body><table>
      <tr><td>公司代號</td><td>2330</td></tr>
      <tr><td>除權/除息交易日：</td><td>113年07月03日</td></tr>
      <tr><td>※除息--普通股：每壹股配發現金(股利) 10 元</td></tr>
    </table></body></html>
    """.encode("utf-8")

    row = parse_mops_detail(
        html,
        key=DetailKey(
            market="twse",
            symbol="2330",
            announcement_date=date(2024, 6, 20),
            sequence=1,
        ),
    )

    assert row["cash_dividend_per_share"] == pytest.approx(10.0)
    assert row["cash_payment_date"] is None


def test_entitlement_input_rejects_tampered_reference(tmp_path) -> None:
    path = tmp_path / "tw_corporate_action_reference.parquet"
    pl.DataFrame(
        {
            "date": [date(2024, 7, 3)],
            "symbol": ["2330"],
            "reference_price": [990.0],
            "event_type": ["息"],
        }
    ).write_parquet(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_suffix(".summary.json").write_text(
        json.dumps(
            {
                "baseline_established": True,
                "coverage_complete": True,
                "failure_count": 0,
                "schema_version": 3,
                "rows": 1,
                "output_receipt": {
                    "size": source_stat(path).st_size,
                    "sha256": digest,
                },
            }
        ),
        encoding="utf-8",
    )

    receipt = _verified_reference_receipt(path)
    assert receipt["rows"] == 1

    path.write_bytes(path.read_bytes() + b"tamper")
    with pytest.raises(ValueError, match="size receipt mismatch"):
        _verified_reference_receipt(path)


def test_entitlement_rechecks_logical_reference_after_working_promotion(tmp_path, monkeypatch):
    from stockagent.data.working_parquet import byte_object_receipt, store_table

    monkeypatch.setattr('stockagent.data_sync.cache_capacity.acquisition_dispatch_status',
                        lambda *args, **kwargs: {'state': 'admitted'})
    reference = tmp_path / "tw_corporate_action_reference.parquet"
    original = pl.DataFrame({"date": [date(2026, 11, 13)], "symbol": ["2330"]})
    original.write_parquet(reference)
    latest = pl.concat([original, original.with_columns(pl.lit(date(2026, 11, 16)).alias("date"))])
    store_table(reference, latest.to_arrow(), source_identity={"provider": "test"})
    reference.with_suffix(".summary.json").write_text(json.dumps({
        "baseline_established": True, "coverage_complete": True,
        "failure_count": 0, "schema_version": 3, "rows": 2,
        "output_receipt": byte_object_receipt(reference),
    }), encoding="utf-8")
    universe = tmp_path / "official_symbol_build_report.csv"
    universe.write_text("symbol\n2330\n", encoding="utf-8")
    proof = _verified_reference_receipt(reference)
    assert proof["logical_path"] == str(reference)
    assert entitlement_downloader._entitlement_input_change_errors(
        proof, entitlement_downloader._file_receipt(universe)) == []


def test_raw_receipt_manifest_binds_request_and_response(tmp_path) -> None:
    output_dir = tmp_path / "public"
    raw_root = output_dir / "raw" / "tw_corporate_action_entitlements"
    receipt_path = raw_root / "lists" / "twse-2330-113-v1.html"
    receipt_path.parent.mkdir(parents=True)
    receipt_path.write_bytes(b"<html>official response</html>")
    request_data = {
        "TYPEK": "sii",
        "co_id": "2330",
        "year": "113",
    }
    _reset_raw_receipt_requests()
    _record_raw_receipt_request(
        receipt_path,
        url="https://example.test/mops",
        data=request_data,
        content=receipt_path.read_bytes(),
    )

    receipt = _write_content_addressed_receipt_manifest(
        output_dir=output_dir,
        raw_root=raw_root,
    )

    manifest_path = output_dir / receipt["relative_path"]
    assert manifest_path.stem == receipt["sha256"]
    assert receipt["entries"] == 1
    row = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert row["path"] == (
        "raw/tw_corporate_action_entitlements/lists/twse-2330-113-v1.html"
    )
    assert row["request"]["data"] == request_data
    assert row["response_sha256"] == hashlib.sha256(
        receipt_path.read_bytes()
    ).hexdigest()

    receipt_path.write_bytes(b"<html>tampered after parse</html>")
    with pytest.raises(RuntimeError, match="changed after it was parsed"):
        _write_content_addressed_receipt_manifest(
            output_dir=output_dir,
            raw_root=raw_root,
        )
