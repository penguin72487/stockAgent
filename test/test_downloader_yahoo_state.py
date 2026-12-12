from __future__ import annotations

from stockagent.data.working_parquet import path_exists, source_stat
from stockagent.data.partitioned_parquet import resolve_source

import argparse
from datetime import datetime, timezone
from datetime import timedelta
import json
import threading
from urllib.error import HTTPError

from stockagent.data import polars_io as pl
from stockagent.data import parquet_io as pq
import pytest

from downloader import download_yahoo_ohlcv as yahoo


def test_audited_current_file_gets_finite_interior_recheck_not_tail_skip(tmp_path, monkeypatch):
    from downloader import quality_priority
    info = yahoo.ExistingFileInfo('2000-01-01', '2026-06-11', None,
        set(yahoo.REPAIR_REQUIRED_COLUMNS), checked_through_date='2026-06-11',
        requested_start_date='2000-01-01', source='yahoo', asset_class='us_stocks')
    monkeypatch.setattr(yahoo, '_load_existing_file_info', lambda *_: info)
    path = tmp_path / 'quality_priority_requests.json'
    payload = {'contract': quality_priority.CONTRACT, 'requests': [{
        'code': 'AAPL', 'reason': 'invalid_values', 'request_id': 'a' * 64,
        'evidence_sha256': 'b' * 64, 'state': 'pending', 'attempts': 0,
        'repair_start_date': '2011-02-03',
        'expires_at_utc': (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()}]}
    path.write_text(json.dumps(payload))
    args = _base_args(tmp_path, asset='us_stocks')
    record = yahoo.SymbolRecord('AAPL', 'Apple Common Stock', 'us_stocks', 'AAPL')
    check = yahoo._resolve_repair_plan('us_stocks', args, [record], tmp_path)[0]
    assert (check.status, check.repair_start_date, check.merge_existing) == ('quality_recheck', '2011-02-03', True)
    payload['requests'][0].update(state='retry_exhausted', attempts=3)
    path.write_text(json.dumps(payload))
    assert yahoo._resolve_repair_plan('us_stocks', args, [record], tmp_path)[0].status == 'current'


def test_quality_original_is_preserved_with_exact_hash_before_replacement(tmp_path):
    from downloader.artifact_io import sha256_file
    original = tmp_path / 'DAMAGED_features.parquet'
    original.write_bytes(b'original truncated source bytes')
    digest = sha256_file(original)
    yahoo._preserve_quality_original(original, tmp_path)
    yahoo._preserve_quality_original(original, tmp_path)
    archive = tmp_path / '_quality_evidence' / digest / original.name
    original.write_bytes(b'subsequent repaired file')
    assert archive.read_bytes() == b'original truncated source bytes'
    assert json.loads((archive.parent / 'receipt.json').read_text())['sha256'] == digest


@pytest.mark.parametrize("unavailable", [False, True])
def test_exact_legacy_crypto_daily_priority_preserves_original_and_is_idempotent(tmp_path, monkeypatch, unavailable):
    from downloader.artifact_io import sha256_file
    from downloader.quality_priority import CONTRACT, pending_requests
    from stockagent.data.partitioned_parquet import ParquetSource
    from stockagent.data.working_parquet import reference_path

    root = tmp_path / "crypto"
    root.mkdir()
    head = root / "MTDUSD_features.parquet"
    head.write_bytes(b"damaged legacy day bars")
    original_sha = sha256_file(head)
    request = {"reason": "structural_integrity_failure", "request_id": "a" * 64,
               "evidence_sha256": "b" * 64, "code": "MTDUSD", "attempts": 1, "state": "legacy_daily_ready",
               "expires_at_utc": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
               "legacy_daily_recovery": {"yahoo_symbol": "MTD21418-USD", "interval": "1d",
                                         "asset_identity_sha256": "c" * 64, "damaged_sha256": original_sha}}
    plan = root / "quality_priority_requests.json"
    plan.write_text(json.dumps({"contract": CONTRACT, "requests": [request]}))
    assert pending_requests(root) == []
    calls = []

    def chart(**kwargs):
        calls.append(kwargs)
        if unavailable:
            raise HTTPError("", 404, "no data", None, None)
        return pl.DataFrame({"Date": [datetime(2026, 1, 4), datetime(2026, 1, 6), datetime(2026, 1, 7)],
                             "Open": [1.0, 2.0, 3.0], "High": [1.5, 2.5, 3.5], "Low": [1.0, 2.0, 3.0],
                             "Close": [1.5, 2.5, 3.5], "Adj Close": [1.5, 2.5, 3.5], "Volume": [0, 20, 30]})

    monkeypatch.setattr(yahoo, "_download_yahoo_chart_frame", chart)
    monkeypatch.setattr(yahoo, "_build_yfinance_rate_limited_session", lambda _: object())
    args = argparse.Namespace(mode="repair", asset="crypto", output_root=tmp_path, output_dir=None,
                              start_date="2020-01-01", end_date="2026-01-06", request_interval=0.125)
    report = yahoo._recover_legacy_crypto_daily(args)
    assert report["provider_calls"] == len(calls) == 1
    assert calls[0]["symbol"] == "MTD21418-USD" and calls[0]["interval"] == "1d"
    assert calls[0]["verify_crypto_identity"] is True and calls[0]["end_date_exclusive"] == "2026-01-07"
    assert sha256_file(head) == original_sha
    assert not (root / "1m").exists()
    if unavailable:
        assert report["results"][0]["state"] == "waiting_verified_backup"
        assert not reference_path(head).exists()
    else:
        assert report["results"][0]["state"] == "daily_history_readback_verified"
        assert report["results"][0]["out_of_window_rows"] == 1
        assert report["results"][0]["last_date"] == "2026-01-06"
        with ParquetSource(head) as saved:
            assert saved.schema.metadata[b"stockagent.yahoo_interval"] == b"1d"
            assert saved.read()["Trading_Volume"].to_pylist() == [0.0, 20.0]
        # A missing queue acknowledgement must not incur another chart call.
        plan.write_text(json.dumps({"contract": CONTRACT, "requests": [request]}))
        resumed = yahoo._recover_legacy_crypto_daily(args)
        assert resumed["results"][0]["reused_existing_generation"] is True
        assert resumed["provider_calls"] == 0
    assert yahoo._recover_legacy_crypto_daily(args)["provider_calls"] == 0
    assert len(calls) == 1


def test_daily_asset_summary_survives_separate_asset_invocations(
    tmp_path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = argparse.Namespace(
        request_interval=0.1,
        asset="us_stocks",
        asset_workers=1,
        mode="daily-update",
        output_root=str(tmp_path),
        end_date="2026-09-23",
        fail_on_any_error=False,
        run_id="registered-daily-20260923T223000123456789Z",
    )
    monkeypatch.setattr(yahoo, "parse_args", lambda: args)
    monkeypatch.setattr(yahoo, "resolve_request_interval", lambda *_: 0.1)
    monkeypatch.setattr(yahoo, "_run_one_asset", lambda asset, _args: (asset, {"repaired": 1}, 12.3456))

    yahoo.main()
    args.asset = "forex"
    yahoo.main()

    us = json.loads((tmp_path / "daily_update_summary.us_stocks.json").read_text())
    forex = json.loads((tmp_path / "daily_update_summary.forex.json").read_text())
    legacy = json.loads((tmp_path / "daily_update_summary.json").read_text())
    assert us["asset_class"] == "us_stocks"
    assert us["elapsed_seconds"] == 12.346
    assert us["end_date"] == "2026-09-23"
    assert us["run_id"] == args.run_id
    assert forex["asset_class"] == "forex"
    assert forex["run_id"] == args.run_id
    assert forex["acquisition_contract"] == yahoo.acquisition_contract("forex")
    assert us["acquisition_contract"] == yahoo.acquisition_contract("us_stocks")
    assert legacy == {"forex": {"repaired": 1}}


def test_symbol_repair_budget_blocks_late_parquet_commit_and_retries(tmp_path, monkeypatch):
    import time

    calls = []

    def slow_fetch(_fn, *, timeout):
        calls.append(timeout)
        time.sleep(0.06)
        return pl.DataFrame()

    monkeypatch.setattr(yahoo, "_fetch_with_hard_timeout", slow_fetch)
    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    result = yahoo._download_symbol(
        "tw_stocks", record, tmp_path, "2000-01-01", "2026-09-23",
        retries=3, refresh=True, symbol_timeout_seconds=0.05,
    )

    assert result.status == "failed"
    assert "timed out" in str(result.message)
    assert len(calls) == 1
    assert 0 < calls[0] <= 0.05
    assert not path_exists(tmp_path / "2330_features.parquet")


def test_hard_fetch_timeout_uses_daemon_and_caps_orphan_threads(monkeypatch):
    gate = threading.Event()
    entered = threading.Event()
    called = []
    limit = threading.BoundedSemaphore(1)
    monkeypatch.setattr(yahoo, "_YAHOO_FETCH_INFLIGHT", limit)

    def blocked():
        called.append(threading.current_thread().daemon)
        entered.set()
        gate.wait(1)

    try:
        with pytest.raises(TimeoutError):
            yahoo._fetch_with_hard_timeout(blocked, timeout=0.02)
        assert entered.is_set()
        assert called == [True]
        with pytest.raises(TimeoutError):
            yahoo._fetch_with_hard_timeout(
                lambda: called.append(False), timeout=0.02
            )
        assert called == [True]
    finally:
        gate.set()
    assert limit.acquire(timeout=1)
    limit.release()


def test_parallel_repair_passes_budget_to_started_symbol_worker(tmp_path, monkeypatch):
    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    seen = []

    def fake_download(*args):
        seen.append(args[-1])
        return yahoo.DownloadResult(
            asset_class="tw_stocks", code=record.code,
            yahoo_symbol=record.yahoo_symbol, market=record.market,
            status="failed", rows=0, output_path=None,
            message="repair timed out after 7s",
        )

    monkeypatch.setattr(yahoo, "_download_symbol", fake_download)
    monkeypatch.setattr(yahoo, "_build_yfinance_rate_limited_session", lambda *_: None)
    monkeypatch.setattr(yahoo, "_warm_yfinance_session", lambda *_: None)
    args = argparse.Namespace(
        request_interval=0, workers=1, end_date="2026-09-23",
        retries=0, rate_limit_abort_after=0,
    )
    results = yahoo._run_parallel_symbol_downloads(
        "tw_stocks", args, tmp_path,
        [(record, "2000-01-01", True, False, None)], "repair:test",
        set(), tmp_path / "blacklist.txt", threading.Lock(),
        set(), tmp_path / "whitelist.txt", threading.Lock(),
        symbol_timeout_seconds=7,
    )

    assert seen == [7]
    assert results[0].status == "failed"


def _write_parquet(frame: pl.DataFrame, path) -> None:
    pq.write_table(frame.to_arrow(), path, compression="snappy", write_statistics=True)


def _yahoo_chart_payload(
    timestamp: int,
    *,
    meta: dict[str, object] | None = None,
    events: dict[str, object] | None = None,
) -> dict[str, object]:
    result: dict[str, object] = {
        "timestamp": [timestamp],
        "indicators": {
            "quote": [
                {
                    "open": [100.0],
                    "high": [101.0],
                    "low": [99.0],
                    "close": [100.5],
                    "volume": [1000.0],
                }
            ],
            "adjclose": [{"adjclose": [50.0]}],
        },
    }
    if meta is not None:
        result["meta"] = meta
    if events is not None:
        result["events"] = events
    return {"chart": {"result": [result], "error": None}}


def _base_args(tmp_path, **overrides):
    values = {
        "asset": "tw_stocks",
        "mode": "daily-update",
        "output_root": str(tmp_path),
        "output_dir": None,
        "start_date": "2000-01-01",
        "end_date": "2026-06-11",
        "limit": None,
        "symbols": None,
        "symbols_file": None,
        "include_tw_delisted": False,
        "include_us_delisted": False,
        "alpha_vantage_api_key": "",
        "repair_overlap_days": 7,
        "precheck_file_timeout_seconds": 0,
        "daily_stale_max_lag_days": 14,
        "daily_discover_symbols": True,
        "daily_retry_known_missing_symbols": False,
        "retry_blacklisted_repair_symbols": False,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def test_daily_resolution_preserves_known_manifest_without_retrying_missing(tmp_path, monkeypatch):
    # A caller-provided namespace is the resolved configuration boundary.  An
    # unrelated in-process workflow may have set this global environment flag,
    # but it must not turn off the repo fallback behind the caller's back.
    monkeypatch.setenv("STOCKAGENT_STRICT_NO_FALLBACK", "1")
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "1111", "name": "tracked", "market": "tw_stocks", "yahoo_symbol": "1111.TW"},
            {"code": "9999", "name": "known_missing", "market": "tw_stocks", "yahoo_symbol": "9999.TW"},
        ]
    ).write_csv(output_dir / "symbols.csv")
    (output_dir / "1111_features.parquet").write_text("placeholder", encoding="utf-8")

    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda asset_class: [])
    monkeypatch.setattr(
        yahoo,
        "_load_repo_symbol_fallback",
        lambda asset_class: [
            yahoo.SymbolRecord("9999", "known_missing", "tw_stocks", "9999.TW"),
            yahoo.SymbolRecord("2222", "repo_new", "tw_stocks", "2222.TW"),
        ],
    )
    monkeypatch.setattr(
        yahoo,
        "_discover_daily_stock_records",
        lambda asset_class, args, cached: [
            yahoo.SymbolRecord("9999", "known_missing", "tw_stocks", "9999.TW"),
            yahoo.SymbolRecord("3333", "discovered_new", "tw_stocks", "3333.TW"),
        ],
    )

    resolution = yahoo._resolve_symbol_resolution("tw_stocks", _base_args(tmp_path))

    assert [record.code for record in resolution.scheduled_records] == ["1111", "2222", "3333"]
    assert [record.code for record in resolution.manifest_records] == ["1111", "9999", "2222", "3333"]


def test_targeted_incremental_resolution_reuses_known_provider_candidates(tmp_path, monkeypatch):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "3303", "name": "existing", "market": "tw_stocks", "yahoo_symbol": "3303.TWO"},
            {"code": "8111", "name": "untargeted", "market": "tw_stocks", "yahoo_symbol": "8111.TWO"},
        ]
    ).write_csv(output_dir / "symbols.csv")
    monkeypatch.setattr(
        yahoo,
        "_load_repo_symbol_fallback",
        lambda _asset: [yahoo.SymbolRecord("8111", "repo", "tw_stocks", "8111.TWO")],
    )
    args = _base_args(tmp_path, symbols=["3303"])

    resolution = yahoo._resolve_symbol_resolution("tw_stocks", args)

    assert [record.code for record in resolution.scheduled_records] == ["3303"]
    assert [record.code for record in resolution.manifest_records] == ["3303", "8111"]
    assert resolution.scheduled_records[0].yahoo_symbol == "3303.TWO"
    assert resolution.manifest_records[0].yahoo_symbol == "3303.TWO"


def test_targeted_repair_preserves_full_cached_manifest(tmp_path, monkeypatch):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "3303", "name": "existing", "market": "tw_stocks", "yahoo_symbol": "3303.TWO"},
            {"code": "2330", "name": "TSMC", "market": "tw_stocks", "yahoo_symbol": "2330.TW"},
        ]
    ).write_csv(output_dir / "symbols.csv")
    args = _base_args(tmp_path, mode="repair", symbols=["3303"])

    resolution = yahoo._resolve_symbol_resolution("tw_stocks", args)

    assert [record.code for record in resolution.scheduled_records] == ["3303"]
    assert resolution.scheduled_records[0].yahoo_symbol == "3303.TWO"
    assert [record.code for record in resolution.manifest_records] == ["3303", "2330"]


def test_targeted_refresh_preserves_full_cached_manifest(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "3303", "name": "existing", "market": "tw_stocks", "yahoo_symbol": "3303.TWO"},
            {"code": "2330", "name": "TSMC", "market": "tw_stocks", "yahoo_symbol": "2330.TW"},
        ]
    ).write_csv(output_dir / "symbols.csv")

    resolution = yahoo._resolve_symbol_resolution(
        "tw_stocks",
        _base_args(tmp_path, mode="download", symbols=["3303"]),
    )

    assert [record.code for record in resolution.scheduled_records] == ["3303"]
    assert resolution.scheduled_records[0].yahoo_symbol == "3303.TWO"
    assert [record.code for record in resolution.manifest_records] == ["3303", "2330"]


def test_targeted_tw_delisted_archive_alias_resolves_provider_symbol():
    record = yahoo._record_from_input("tw_stocks", "9801_TW")

    assert record == yahoo.SymbolRecord(
        code="9801_TW",
        name="9801 (delisted)",
        market="tw_delisted",
        yahoo_symbol="9801.TW",
    )


def test_targeted_download_report_preserves_other_manifest_terminal_rows(tmp_path):
    old_result = yahoo.DownloadResult(
        asset_class="tw_stocks",
        code="2833",
        yahoo_symbol="2833.TW",
        market="tw_delisted",
        status="not_found",
        rows=0,
        output_path=None,
    )
    yahoo._write_download_artifacts(tmp_path, "tw_stocks", [old_result])

    refreshed = yahoo.DownloadResult(
        asset_class="tw_stocks",
        code="2330",
        yahoo_symbol="2330.TW",
        market="listed",
        status="updated",
        rows=10,
        output_path="2330_features.parquet",
    )
    yahoo._write_download_artifacts(
        tmp_path,
        "tw_stocks",
        [refreshed],
        manifest_codes={"2330", "2833"},
    )

    report = pl.read_csv(tmp_path / "download_report.csv")
    assert dict(zip(report["code"].cast(pl.String), report["status"], strict=True)) == {
        "2833": "not_found",
        "2330": "updated",
    }
    summary = json.loads((tmp_path / "download_summary.json").read_text())
    assert summary["symbol_count"] == report.height == 2
    assert sum(summary["status_counts"].values()) == summary["symbol_count"]
    assert summary["run_symbol_count"] == 1
    assert summary["manifest_symbol_count"] == 2


def _report_result(code, *, status="updated", rows=10):
    return yahoo.DownloadResult(
        asset_class="tw_stocks", code=code, yahoo_symbol=f"{code}.TW",
        market="listed", status=status, rows=rows,
        output_path=f"{code}_features.parquet",
    )


def test_targeted_download_report_preserves_leading_zero_codes(tmp_path):
    yahoo._write_download_artifacts(tmp_path, "tw_stocks", [_report_result("0050")])
    yahoo._write_download_artifacts(
        tmp_path, "tw_stocks", [_report_result("2330")],
        manifest_codes={"0050", "2330"},
    )
    report = pl.read_csv(tmp_path / "download_report.csv", schema_overrides={"code": pl.String})
    assert report["code"].to_list() == ["0050", "2330"]


@pytest.mark.parametrize("old_report", ["broken\nreceipt\n", ""])
def test_targeted_download_refuses_to_erase_unreadable_previous_report(tmp_path, old_report):
    report = tmp_path / "download_report.csv"
    report.write_text(old_report)
    summary = tmp_path / "download_summary.json"
    summary.write_text('{"old": true}')
    with pytest.raises(ValueError, match="previous download report"):
        yahoo._write_download_artifacts(
            tmp_path, "tw_stocks", [_report_result("2330")],
            manifest_codes={"0050", "2330"},
        )
    assert report.read_text() == old_report
    assert summary.read_text() == '{"old": true}'


def test_complete_download_can_replace_unreadable_previous_report(tmp_path):
    (tmp_path / "download_report.csv").write_text("broken\nreceipt\n")
    yahoo._write_download_artifacts(
        tmp_path, "tw_stocks", [_report_result("2330")], manifest_codes={"2330"},
    )
    assert pl.read_csv(tmp_path / "download_report.csv").height == 1


def test_failed_report_publication_preserves_previous_artifacts(tmp_path, monkeypatch):
    from downloader import artifact_io

    yahoo._write_download_artifacts(tmp_path, "tw_stocks", [_report_result("0050")])
    before = {name: (tmp_path / name).read_bytes() for name in (
        "download_report.csv", "download_summary.json",
    )}
    def reject_replace(source, target):
        raise OSError("simulated replace failure")
    monkeypatch.setattr(artifact_io.os, "replace", reject_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        yahoo._write_download_artifacts(
            tmp_path, "tw_stocks", [_report_result("2330")],
            manifest_codes={"0050", "2330"},
        )
    for name, payload in before.items():
        assert (tmp_path / name).read_bytes() == payload
    assert not list(tmp_path.glob(".*.tmp"))


def test_tw_exchange_parser_excludes_warrant_like_listings(monkeypatch):
    def fake_read_html_table_rows(url):
        if "strMode=2" not in url:
            return []
        return [
            ["股票"],
            ["2330 台積電", "", "", "上市"],
            ["2888A 華南金甲特", "", "", "上市"],
            ["030037 景碩群益57購01", "", "", "上市"],
            ["03003T 聯發科群益5A售09", "", "", "上市"],
            ["03006X 元展06", "", "", "上市"],
            ["ETF"],
            ["0050 元大台灣50", "", "", "上市"],
            ["00632R 元大台灣50反1", "", "", "上市"],
            ["087644 臺股指凱基58購01", "", "", "上市"],
        ]

    monkeypatch.setattr(yahoo, "_read_html_table_rows", fake_read_html_table_rows)

    records = yahoo._load_tw_symbols_from_exchange()
    by_code = {record.code: record for record in records}

    assert {"2330", "0050", "00632R"}.issubset(by_code)
    assert {"2888A", "030037", "03003T", "03006X", "087644"}.isdisjoint(
        by_code
    )


def test_official_tw_delisted_parquets_keep_only_stock_and_etf(tmp_path):
    public_dir = tmp_path / "data_tw_public"
    public_dir.mkdir()
    _write_parquet(
        pl.DataFrame(
            [
                {"symbol": "2330", "company_name": "台積電"},
                {"symbol": "0050", "company_name": "元大台灣50"},
                {"symbol": "2888A", "company_name": "華南金甲特"},
                {"symbol": "030037", "company_name": "景碩群益57購01"},
                {"symbol": "01001T", "company_name": "土銀富邦R1"},
            ]
        ),
        public_dir / "twse_delisted_company.parquet",
    )
    _write_parquet(
        pl.DataFrame(
            [
                {"symbol": "6488", "company_name": "環球晶"},
                {"symbol": "006201", "company_name": "元大富櫃50"},
                {"symbol": "020001", "company_name": "富邦特選蘋果N"},
                {"symbol": "726001", "company_name": "上櫃權證"},
            ]
        ),
        public_dir / "tpex_delisted_company.parquet",
    )

    records = yahoo._load_tw_delisted_symbols_from_parquet(public_dir)

    assert [
        (record.code, record.name, record.market, record.yahoo_symbol)
        for record in records
    ] == [
        ("2330_TW", "台積電", "tw_delisted", "2330.TW"),
        ("0050_TW", "元大台灣50", "tw_delisted", "0050.TW"),
        ("6488_TWO", "環球晶", "tw_delisted", "6488.TWO"),
        ("006201_TWO", "元大富櫃50", "tw_delisted", "006201.TWO"),
    ]


@pytest.mark.parametrize("exchange_fails", [False, True])
def test_tw_repair_unions_live_cached_repo_and_tracked_symbols(
    tmp_path,
    monkeypatch,
    exchange_fails,
):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {
                "code": "2330",
                "name": "stale cached name",
                "market": "tw_stocks",
                "yahoo_symbol": "2330.TW",
            },
            {
                "code": "7777",
                "name": "cached historical",
                "market": "tw_delisted",
                "yahoo_symbol": "7777.TW",
            },
        ]
    ).write_csv(output_dir / "symbols.csv")
    (output_dir / "9999_features.parquet").write_text(
        "tracked placeholder",
        encoding="utf-8",
    )

    def load_exchange():
        if exchange_fails:
            raise RuntimeError("exchange unavailable")
        return [yahoo.SymbolRecord("2330", "live name", "listed", "2330.TW")]

    monkeypatch.setattr(yahoo, "_load_tw_symbols_from_exchange", load_exchange)
    monkeypatch.setattr(
        yahoo,
        "_load_repo_symbol_fallback",
        lambda _asset: [
            yahoo.SymbolRecord("8888", "repo historical", "tw_delisted", "8888.TW"),
            yahoo.SymbolRecord("03003T", "warrant", "listed", "03003T.TW"),
        ],
    )
    monkeypatch.setattr(yahoo, "_load_tw_symbols_from_local_manifest", lambda: [])
    monkeypatch.setattr(yahoo, "_load_tw_symbols_from_local_parquet", lambda: [])
    monkeypatch.setattr(
        yahoo,
        "_load_tw_delisted_symbols_from_parquet",
        lambda _root: [
            yahoo.SymbolRecord(
                "9999_TW",
                "official delisted",
                "tw_delisted",
                "9999.TW",
            )
        ],
    )
    monkeypatch.setattr(yahoo, "_load_tw_delisted_symbols", lambda: [])
    monkeypatch.setattr(
        yahoo,
        "_fetch_with_hard_timeout",
        lambda function, timeout: function(),
    )

    resolution = yahoo._resolve_symbol_resolution(
        "tw_stocks",
        _base_args(tmp_path, mode="repair"),
    )

    assert [record.code for record in resolution.scheduled_records] == [
        "2330",
        "7777",
        "8888",
        "9999",
    ]
    assert [record.code for record in resolution.manifest_records] == [
        "2330",
        "7777",
        "8888",
        "9999",
    ]
    assert resolution.scheduled_records[0].name == (
        "stale cached name" if exchange_fails else "live name"
    )
    by_code = {record.code: record for record in resolution.scheduled_records}
    # Durable official lifecycle evidence remains authoritative even when the
    # current exchange discovery is temporarily unavailable.
    assert by_code["9999"].market == "tw_delisted"


def test_tw_repair_reconciles_cached_plain_code_with_official_delisting(
    tmp_path,
    monkeypatch,
):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    cached = [
        yahoo.SymbolRecord("2833", "台壽保", "tw_stocks", "2833.TW"),
    ]
    monkeypatch.setattr(
        yahoo,
        "_load_tw_symbols_from_exchange",
        lambda: [yahoo.SymbolRecord("2330", "台積電", "listed", "2330.TW")],
    )
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda _asset: [])
    monkeypatch.setattr(yahoo, "_load_tw_symbols_from_local_manifest", lambda: [])
    monkeypatch.setattr(yahoo, "_load_tw_symbols_from_local_parquet", lambda: [])
    monkeypatch.setattr(yahoo, "_load_local_tracked_records", lambda *_args: [])
    monkeypatch.setattr(
        yahoo,
        "_load_tw_delisted_symbols_from_parquet",
        lambda _root: [
            yahoo.SymbolRecord("2833_TW", "台壽保", "tw_delisted", "2833.TW")
        ],
    )
    monkeypatch.setattr(yahoo, "_load_tw_delisted_symbols", lambda: [])
    monkeypatch.setattr(
        yahoo,
        "_fetch_with_hard_timeout",
        lambda function, timeout: function(),
    )

    records = yahoo._resolve_tw_symbols(
        _base_args(
            tmp_path,
            mode="repair",
            include_tw_delisted=True,
            tw_delisted_dir=tmp_path,
        ),
        cached,
    )

    by_code = {record.code: record for record in records}
    assert by_code["2330"].market == "listed"
    assert by_code["2833"].market == "tw_delisted"


def test_strict_no_fallback_rejects_tw_symbol_discovery_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(yahoo, "_load_tw_symbols_from_exchange", lambda: (_ for _ in ()).throw(RuntimeError("offline")))
    monkeypatch.setattr(
        yahoo,
        "_load_repo_symbol_fallback",
        lambda asset_class: [yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")],
    )

    with pytest.raises(RuntimeError, match="strict_no_fallback=true"):
        yahoo._resolve_tw_symbols(_base_args(tmp_path, strict_no_fallback=True), cached=[])


def test_daily_resolution_prunes_cached_tw_warrants_from_manifest_and_schedule(tmp_path, monkeypatch):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "2330", "name": "台積電", "market": "tw_stocks", "yahoo_symbol": "2330.TW"},
            {"code": "03003T", "name": "聯發科群益5A售09", "market": "listed", "yahoo_symbol": "03003T.TW"},
            {"code": "030037", "name": "景碩群益57購01", "market": "listed", "yahoo_symbol": "030037.TW"},
        ]
    ).write_csv(output_dir / "symbols.csv")

    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda asset_class: [])
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda asset_class: [])
    monkeypatch.setattr(
        yahoo,
        "_discover_daily_stock_records",
        lambda asset_class, args, cached: [
            yahoo.SymbolRecord("2330", "台積電", "listed", "2330.TW"),
            yahoo.SymbolRecord("0050", "元大台灣50", "listed", "0050.TW"),
        ],
    )

    resolution = yahoo._resolve_symbol_resolution("tw_stocks", _base_args(tmp_path))

    assert [record.code for record in resolution.scheduled_records] == ["2330", "0050"]
    assert [record.code for record in resolution.manifest_records] == ["2330", "0050"]
    assert {"03003T", "030037"}.isdisjoint({record.code for record in resolution.scheduled_records})
    assert {"03003T", "030037"}.isdisjoint({record.code for record in resolution.manifest_records})


def test_tw_daily_cache_fast_path_prunes_unsupported_cached_records(tmp_path):
    cached = [
        yahoo.SymbolRecord("2330", "台積電", "tw_stocks", "2330.TW"),
        yahoo.SymbolRecord("03003T", "聯發科群益5A售09", "listed", "03003T.TW"),
    ]

    records = yahoo._resolve_tw_symbols(_base_args(tmp_path, daily_discover_symbols=False), cached)

    assert [record.code for record in records] == ["2330"]


def test_tw_manifest_writer_excludes_classifier_rejected_records_with_receipt(
    tmp_path,
):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    records = [
        yahoo.SymbolRecord("2330", "台積電", "listed", "2330.TW"),
        yahoo.SymbolRecord("0050", "元大台灣50", "listed", "0050.TW"),
        yahoo.SymbolRecord("1214_TW", "尚德實業", "tw_delisted", "1214.TW"),
        yahoo.SymbolRecord("1101B", "台泥乙特", "listed", "1101B.TW"),
        yahoo.SymbolRecord(
            "2888A_TW",
            "華南金甲特",
            "tw_delisted",
            "2888A.TW",
        ),
    ]

    yahoo._write_symbol_manifest(
        output_dir,
        records,
        asset_class="tw_stocks",
    )

    manifest = pl.read_csv(output_dir / "symbols.csv")
    assert manifest["code"].to_list() == ["2330", "0050", "1214_TW"]
    summary = json.loads(
        (output_dir / "symbols_manifest_summary.json").read_text(encoding="utf-8")
    )
    assert summary["included_record_count"] == 3
    assert summary["excluded_record_count"] == 2
    assert summary["excluded_reason_counts"] == {
        yahoo.TW_SECURITY_CLASSIFIER_EXCLUSION_REASON: 2
    }
    assert {row["code"] for row in summary["excluded_records"]} == {
        "1101B",
        "2888A_TW",
    }


def test_us_broker_filter_keeps_delisted_common_but_excludes_special_tools():
    records = [
        yahoo.SymbolRecord("AAPL", "Apple Inc. - Common Stock", "us_stocks", "AAPL"),
        yahoo.SymbolRecord("TSM", "Taiwan Semiconductor Manufacturing Company Ltd. ADR", "us_stocks", "TSM"),
        yahoo.SymbolRecord("SPY", "SPDR S&P 500 ETF", "us_stocks", "SPY"),
        yahoo.SymbolRecord("OLD_DL", "Old Winner Corp. - Common Stock", "us_delisted", "OLD"),
        yahoo.SymbolRecord("AACIW", "Armada Acquisition Corp. III - Warrant", "us_stocks", "AACIW"),
        yahoo.SymbolRecord("AACIR", "Armada Acquisition Corp. III - Rights", "us_stocks", "AACIR"),
        yahoo.SymbolRecord("AACIU", "Armada Acquisition Corp. III - Units", "us_stocks", "AACIU"),
        yahoo.SymbolRecord("BHFAL", "Brighthouse Financial, Inc. - Junior Subordinated Debentures due 2058", "us_stocks", "BHFAL"),
        yahoo.SymbolRecord("ACGLN", "Arch Capital Group Ltd. - Depositary Shares representing Preferred Shares", "us_stocks", "ACGLN"),
    ]

    filtered = yahoo._filter_us_records_for_broker_tradable_universe(records)

    assert [record.code for record in filtered] == ["AAPL", "TSM", "SPY", "OLD_DL"]


def test_us_daily_resolution_prunes_cached_untradable_tools_from_manifest_and_schedule(tmp_path, monkeypatch):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "AAPL", "name": "Apple Inc. - Common Stock", "market": "us_stocks", "yahoo_symbol": "AAPL"},
            {"code": "AACIW", "name": "Armada Acquisition Corp. III - Warrant", "market": "us_stocks", "yahoo_symbol": "AACIW"},
            {"code": "OLD_DL", "name": "Old Winner Corp. - Common Stock", "market": "us_delisted", "yahoo_symbol": "OLD"},
        ]
    ).write_csv(output_dir / "symbols.csv")
    (output_dir / "AAPL_features.parquet").write_text("placeholder", encoding="utf-8")
    (output_dir / "AACIW_features.parquet").write_text("placeholder", encoding="utf-8")
    (output_dir / "OLD_DL_features.parquet").write_text("placeholder", encoding="utf-8")

    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda asset_class: [])
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda asset_class: [])
    monkeypatch.setattr(yahoo, "_discover_daily_stock_records", lambda asset_class, args, cached: [])

    resolution = yahoo._resolve_symbol_resolution("us_stocks", _base_args(tmp_path, asset="us_stocks"))

    assert {record.code for record in resolution.scheduled_records} == {"AAPL", "OLD_DL"}
    assert {record.code for record in resolution.manifest_records} == {"AAPL", "OLD_DL"}


@pytest.mark.parametrize("discovery_fails", [False, True])
def test_us_repair_preserves_cached_and_local_history_universe(
    tmp_path, monkeypatch, discovery_fails,
):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    cached = [
        yahoo.SymbolRecord("OLD_DL", "Historical Common Stock", "us_delisted", "OLD"),
        yahoo.SymbolRecord("ADR", "Historical ADR", "us_stocks", "ADR"),
        yahoo.SymbolRecord("ETF", "Preserved ETF Name", "us_stocks", "ETF"),
    ]
    fresh = [yahoo.SymbolRecord("ETF", "Fresh ETF Name", "us_stocks", "ETF")]
    fallback = [
        yahoo.SymbolRecord("LOCAL", "Local Common Stock", "us_stocks", "LOCAL"),
        yahoo.SymbolRecord("LOCALW", "Local Warrants", "us_stocks", "LOCALW"),
        yahoo.SymbolRecord("LOCALR", "Local Rights", "us_stocks", "LOCALR"),
        yahoo.SymbolRecord("LOCALU", "Local Units", "us_stocks", "LOCALU"),
    ]
    originals = {}
    for code in ("LOCAL", "LOCALW", "LOCALR", "LOCALU", "UNKNOWN"):
        path = output_dir / f"{code}_features.parquet"
        path.write_bytes(b"retained historical source, never read by resolver")
        originals[path] = resolve_source(path).read_bytes()
    monkeypatch.setattr(yahoo, "_resolve_cached_manifest", lambda *_: cached)
    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda *_: [])
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda *_: fallback)

    def fetch(_fn, **_kwargs):
        if discovery_fails:
            raise TimeoutError("listing discovery unavailable")
        return fresh

    monkeypatch.setattr(yahoo, "_fetch_with_hard_timeout", fetch)
    resolution = yahoo._resolve_symbol_resolution(
        "us_stocks", _base_args(tmp_path, asset="us_stocks", mode="repair"),
    )
    expected = {"OLD_DL", "ADR", "ETF", "LOCAL", "UNKNOWN"}
    assert {r.code for r in resolution.scheduled_records} == expected
    assert {r.code for r in resolution.manifest_records} == expected
    records = {r.code: r for r in resolution.manifest_records}
    assert records["OLD_DL"] == cached[0]
    assert records["ETF"] == cached[2]
    assert records["LOCAL"].name == "Local Common Stock"
    assert records["UNKNOWN"].name == "UNKNOWN"  # Unknown is not inferred delisted.
    assert all(resolve_source(path).read_bytes() == content for path, content in originals.items())


def test_us_repair_limit_does_not_shrink_manifest_or_add_untracked_fallback(
    tmp_path, monkeypatch,
):
    cached = [yahoo.SymbolRecord("OLD", "Old Common Stock", "us_stocks", "OLD")]
    fresh = [yahoo.SymbolRecord("NEW", "New Common Stock", "us_stocks", "NEW")]
    monkeypatch.setattr(yahoo, "_resolve_cached_manifest", lambda *_: cached)
    monkeypatch.setattr(yahoo, "_load_local_tracked_records", lambda *_: [])
    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda *_: [])
    monkeypatch.setattr(
        yahoo, "_load_repo_symbol_fallback",
        lambda *_: [yahoo.SymbolRecord("OTHER", "Untracked Stock", "us_stocks", "OTHER")],
    )
    monkeypatch.setattr(yahoo, "_fetch_with_hard_timeout", lambda *_a, **_kw: fresh)
    resolution = yahoo._resolve_symbol_resolution(
        "us_stocks", _base_args(tmp_path, asset="us_stocks", mode="repair", limit=1),
    )
    assert [r.code for r in resolution.scheduled_records] == ["OLD"]
    assert [r.code for r in resolution.manifest_records] == ["OLD", "NEW"]


def test_us_daily_does_not_reintroduce_excluded_local_files_after_manifest_repair(
    tmp_path, monkeypatch,
):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    pl.DataFrame([
        {"code": "LOCALW", "name": "LOCALW", "market": "us_stocks", "yahoo_symbol": "LOCALW"},
        {"code": "OLD", "name": "Old Common Stock", "market": "us_stocks", "yahoo_symbol": "OLD"},
    ]).write_csv(output_dir / "symbols.csv")
    for code in ("LOCALW", "LOCALU", "OLD"):
        (output_dir / f"{code}_features.parquet").write_bytes(b"untouched source")
    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda *_: [])
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda *_: [
        yahoo.SymbolRecord("LOCALW", "Local Warrants", "us_stocks", "LOCALW"),
        yahoo.SymbolRecord("LOCALU", "Local Units", "us_stocks", "LOCALU"),
    ])
    monkeypatch.setattr(yahoo, "_discover_daily_stock_records", lambda *_: [])

    resolution = yahoo._resolve_symbol_resolution(
        "us_stocks", _base_args(tmp_path, asset="us_stocks"),
    )
    assert [r.code for r in resolution.scheduled_records] == ["OLD"]
    assert [r.code for r in resolution.manifest_records] == ["OLD"]
    assert all(
        (output_dir / f"{code}_features.parquet").read_bytes() == b"untouched source"
        for code in ("LOCALW", "LOCALU", "OLD")
    )


def test_us_name_enrichment_preserves_identity_and_does_not_guess_archive_aliases():
    records = [
        yahoo.SymbolRecord("OLD", "Old Common Stock", "us_delisted", "OLD-ORIGINAL"),
        yahoo.SymbolRecord("DUP", "DUP", "us_stocks", "DUP-ALIAS"),
        yahoo.SymbolRecord("OLD_DL", "OLD_DL", "us_delisted", "OLD"),
    ]
    references = [
        yahoo.SymbolRecord("OLD", "New Company Warrants", "us_stocks", "OLD"),
        yahoo.SymbolRecord("DUP", "Source Description", "us_delisted", "OTHER"),
        yahoo.SymbolRecord("DUP", "Lower Priority Description", "us_stocks", "DUP"),
    ]
    enriched = yahoo._enrich_us_symbol_names(records, references)
    assert enriched[0] == records[0]
    assert enriched[1] == yahoo.SymbolRecord("DUP", "Source Description", "us_stocks", "DUP-ALIAS")
    assert enriched[2] == records[2]


def test_us_targeted_repair_retains_unscheduled_manifest_metadata(tmp_path, monkeypatch):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    rows = [
        {"code": "OLD_DL", "name": "Historical Common Stock", "market": "us_delisted", "yahoo_symbol": "OLD"},
        {"code": "ETF", "name": "Local ETF Name", "market": "us_stocks", "yahoo_symbol": "ETF"},
    ]
    pl.DataFrame(rows).write_csv(output_dir / "symbols.csv")
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda *_: [])
    resolution = yahoo._resolve_symbol_resolution(
        "us_stocks", _base_args(tmp_path, asset="us_stocks", mode="repair", symbols=["ETF"]),
    )
    assert [r.code for r in resolution.scheduled_records] == ["ETF"]
    assert [r.code for r in resolution.manifest_records] == ["OLD_DL", "ETF"]
    assert resolution.manifest_records[0].market == "us_delisted"
    assert resolution.manifest_records[0].yahoo_symbol == "OLD"
    assert resolution.manifest_records[1].name == "Local ETF Name"


def test_us_repair_strict_discovery_failure_remains_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda *_: [])
    monkeypatch.setattr(
        yahoo, "_fetch_with_hard_timeout",
        lambda *_a, **_kw: (_ for _ in ()).throw(TimeoutError("unavailable")),
    )
    with pytest.raises(RuntimeError, match="strict_no_fallback=true"):
        yahoo._resolve_us_symbols(
            _base_args(tmp_path, asset="us_stocks", mode="repair", strict_no_fallback=True),
            [yahoo.SymbolRecord("OLD", "Old Stock", "us_stocks", "OLD")],
        )


def test_us_strict_repair_does_not_expand_fresh_discovery_with_local_history(tmp_path, monkeypatch):
    fresh = [yahoo.SymbolRecord("NEW", "New Common Stock", "us_stocks", "NEW")]
    monkeypatch.setattr(
        yahoo, "_load_repo_symbol_fallback",
        lambda *_: [yahoo.SymbolRecord("REPO", "Repo Stock", "us_stocks", "REPO")],
    )
    monkeypatch.setattr(yahoo, "_fetch_with_hard_timeout", lambda *_a, **_kw: fresh)

    def forbidden_local_scan(*_args):
        pytest.fail("strict discovery must not add the local universe")

    monkeypatch.setattr(yahoo, "_load_local_tracked_records", forbidden_local_scan)
    records = yahoo._resolve_us_symbols(
        _base_args(tmp_path, asset="us_stocks", mode="repair", strict_no_fallback=True),
        [yahoo.SymbolRecord("OLD", "Old Stock", "us_stocks", "OLD")],
    )
    assert records == fresh


@pytest.mark.parametrize("source", ["cboe", None])
def test_us_history_head_cannot_merge_unverified_source(tmp_path, monkeypatch, source):
    info = yahoo.ExistingFileInfo(
        "2010-01-01", "2026-06-01", None, set(yahoo.REPAIR_REQUIRED_COLUMNS),
        checked_through_date="2026-06-11", requested_start_date="2000-01-01",
        source=source, asset_class="us_stocks", metadata_error=f"source={source!r}",
    )
    monkeypatch.setattr(yahoo, "_load_existing_file_info", lambda *_: info)
    checks = yahoo._resolve_repair_plan(
        "us_stocks",
        _base_args(
            tmp_path, asset="us_stocks", mode="repair", verify_us_history_head=True,
            start_date="1900-01-01",
        ),
        [yahoo.SymbolRecord("OLD", "Old Common Stock", "us_stocks", "OLD")],
        tmp_path,
    )
    assert [(c.status, c.merge_existing) for c in checks] == [("metadata_invalid", False)]


def test_unavailable_yahoo_timezone_message_is_blacklist_trigger():
    captured = "$03003T.TW: possibly delisted; no timezone found"

    assert yahoo._captured_indicates_unavailable(captured.lower())


def test_report_frame_handles_late_optional_string_values():
    rows = [{"code": str(i), "message": None} for i in range(101)]
    rows.append({"code": "9999", "message": "All candidate Yahoo symbols are in blacklist."})

    frame = yahoo._report_frame_from_rows(rows, ["code", "message"])

    assert frame.schema["message"] == pl.String
    assert frame["message"].to_list()[-1] == "All candidate Yahoo symbols are in blacklist."


def test_blacklisted_missing_symbols_skip_repair_until_forced(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    (output_dir / "yahoo_blacklist.txt").write_text("9999.TW\n", encoding="utf-8")
    record = yahoo.SymbolRecord("9999", "known_missing", "tw_stocks", "9999.TW")

    checks = yahoo._resolve_repair_plan("tw_stocks", _base_args(tmp_path), [record], output_dir)
    assert [(check.status, check.repair_start_date) for check in checks] == [("not_found_skip", None)]

    forced = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path, retry_blacklisted_repair_symbols=True),
        [record],
        output_dir,
    )
    assert [(check.status, check.repair_start_date) for check in forced] == [("missing", "2000-01-01")]


def test_repair_plan_separates_new_symbols_and_delisted_symbols(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    new_record = yahoo.SymbolRecord("2222", "new_listing", "tw_stocks", "2222.TW")
    delisted_record = yahoo.SymbolRecord("1111_TW", "delisted", "tw_delisted", "1111.TW")

    checks = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path),
        [new_record, delisted_record],
        output_dir,
        new_codes={"2222"},
    )

    assert [(check.record.code, check.status, check.repair_start_date) for check in checks] == [
        ("2222", "new_symbol", "2000-01-01"),
        ("1111_TW", "delisted_no_history", None),
    ]


def test_verify_tw_delisted_history_repairs_missing_file_and_start_receipt(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-06-11"],
                "open": [100.0],
                "max": [102.0],
                "min": [99.0],
                "close": [101.0],
                "adjclose": [101.0],
                "Trading_Volume": [1000],
            }
        ),
        output_dir / "1111_TW_features.parquet",
        asset_class="tw_stocks",
        requested_end_date="2026-06-11",
    )
    records = [
        yahoo.SymbolRecord("1111_TW", "old listed stock", "tw_delisted", "1111.TW"),
        yahoo.SymbolRecord("2222_TWO", "old OTC stock", "tw_delisted", "2222.TWO"),
    ]

    checks = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path, verify_tw_delisted_history=True),
        records,
        output_dir,
    )

    assert [
        (check.record.code, check.status, check.repair_start_date, check.merge_existing)
        for check in checks
    ] == [
        ("1111_TW", "historical_start_unverified", "2000-01-01", True),
        ("2222_TWO", "missing", "2000-01-01", False),
    ]


def test_terminal_unavailable_quarantines_unverified_history_with_jsonl_receipt(
    tmp_path,
):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2833_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2015-10-13"],
                "open": [10.0],
                "max": [10.5],
                "min": [9.5],
                "close": [10.1],
                "adjclose": [10.1],
                "Trading_Volume": [1000],
            }
        ),
        output_path,
        asset_class="tw_stocks",
        requested_end_date="2026-06-11",
    )
    from stockagent.data.parquet_lineage import ParquetLineage
    with ParquetLineage(output_path) as snapshot:
        original_lineage = snapshot.identity
    original_source = resolve_source(output_path)
    original_hash = yahoo._sha256_file(original_source)
    original_bytes = source_stat(output_path).st_size
    record = yahoo.SymbolRecord("2833", "old bank", "tw_stocks", "2833.TW")
    check = yahoo.RepairCheck(
        record=record,
        status="historical_start_unverified",
        output_path=output_path,
        first_date="2000-01-04",
        last_date="2015-10-13",
        repair_start_date="2000-01-01",
        merge_existing=True,
        message="requested_start=2000-01-01, checked_start=None",
    )
    result = yahoo.DownloadResult(
        asset_class="tw_stocks",
        code="2833",
        yahoo_symbol="2833.TW",
        market="tw_stocks",
        status="failed",
        rows=0,
        output_path=None,
        message="2833.TW: possibly delisted; no timezone found",
    )

    transformed = yahoo._transform_repair_result(
        result,
        check,
        output_dir=output_dir,
    )

    assert transformed.status == "not_found"
    assert transformed.output_path is None
    assert not path_exists(output_path)
    quarantine_dir = output_dir / "quarantine" / "unverified_yahoo"
    quarantined = list(quarantine_dir.glob("2833_features.*.source.json"))
    assert len(quarantined) == 1
    assert original_hash[:16] in quarantined[0].name
    assert yahoo._sha256_file(original_source) == original_hash
    assert original_source.stat().st_size == original_bytes
    events = [
        json.loads(line)
        for line in (quarantine_dir / "events.jsonl").read_text(
            encoding="utf-8"
        ).splitlines()
    ]
    assert len(events) == 1
    assert events[0] == {
        "timestamp_utc": events[0]["timestamp_utc"],
        "code": "2833",
        "yahoo_symbol": "2833.TW",
        "original_path": str(output_path),
        "quarantine_path": str(quarantined[0]),
        "contract": "yahoo_quarantined_working_source_v1",
        "source_byte_lineage": original_lineage,
        "preserved_baseline": None,
        "precheck_status": "historical_start_unverified",
        "reason": events[0]["reason"],
    }
    assert datetime.fromisoformat(events[0]["timestamp_utc"]).tzinfo is not None
    assert "terminal unavailable" in events[0]["reason"]


def test_unverified_history_is_not_quarantined_on_transport_failure(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2833_features.parquet"
    _write_parquet(pl.DataFrame({"date": ["2015-10-13"], "close": [10.1]}), output_path)
    record = yahoo.SymbolRecord("2833", "old bank", "tw_stocks", "2833.TW")
    check = yahoo.RepairCheck(
        record=record,
        status="historical_start_unverified",
        output_path=output_path,
        first_date="2015-10-13",
        last_date="2015-10-13",
        repair_start_date="2000-01-01",
    )
    result = yahoo.DownloadResult(
        asset_class="tw_stocks",
        code="2833",
        yahoo_symbol="2833.TW",
        market="tw_stocks",
        status="failed",
        rows=0,
        output_path=None,
        message="2833.TW: connection reset by peer",
    )

    transformed = yahoo._transform_repair_result(
        result,
        check,
        output_dir=output_dir,
    )

    assert transformed.status == "failed"
    assert path_exists(output_path)


def test_us_history_head_extension_preserves_local_rows_if_upstream_is_gone(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    output_path = output_dir / "AAPL_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2000-01-03"],
                "open": [1.0],
                "max": [1.0],
                "min": [1.0],
                "close": [1.0],
                "adjclose": [1.0],
                "Trading_Volume": [1000.0],
            }
        ),
        output_path,
        asset_class="us_stocks",
        requested_start_date="2000-01-01",
        requested_end_date="2026-09-16",
    )
    record = yahoo.SymbolRecord("AAPL", "Apple", "us_stocks", "AAPL")
    args = _base_args(
        tmp_path,
        mode="repair",
        start_date="1900-01-01",
        end_date="2026-09-16",
        verify_us_history_head=True,
    )
    check = yahoo._resolve_repair_plan("us_stocks", args, [record], output_dir)[0]
    assert (check.status, check.repair_start_date, check.merge_existing) == (
        "historical_head_extension", "1900-01-01", True
    )
    result = yahoo.DownloadResult(
        asset_class="us_stocks",
        code="AAPL",
        yahoo_symbol="AAPL",
        market="us_stocks",
        status="not_found",
        rows=0,
        output_path=None,
        message="Yahoo no longer serves this symbol",
    )
    transformed = yahoo._transform_repair_result(result, check, output_dir=output_dir)
    assert transformed.status == "history_extension_unavailable"
    assert transformed.rows == 1
    assert transformed.output_path == str(output_path)
    assert path_exists(output_path)
    assert not path_exists(output_dir / "quarantine")


def test_us_history_head_verification_is_opt_in(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    output_path = output_dir / "AAPL_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-09-16"],
                "open": [1.0],
                "max": [1.0],
                "min": [1.0],
                "close": [1.0],
                "adjclose": [1.0],
                "Trading_Volume": [1000.0],
            }
        ),
        output_path,
        asset_class="us_stocks",
        requested_start_date="2000-01-01",
        requested_end_date="2026-09-16",
    )
    record = yahoo.SymbolRecord("AAPL", "Apple", "us_stocks", "AAPL")
    args = _base_args(
        tmp_path,
        mode="daily-update",
        start_date="1900-01-01",
        end_date="2026-09-16",
        verify_us_history_head=False,
    )
    check = yahoo._resolve_repair_plan("us_stocks", args, [record], output_dir)[0]
    assert check.status == "current"
    assert not path_exists(output_dir / "quarantine")


def test_unverified_yahoo_quarantine_never_overwrites_and_appends_jsonl(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2833_features.parquet"
    record = yahoo.SymbolRecord("2833", "old bank", "tw_stocks", "2833.TW")
    payload = pl.DataFrame({"date": ["2015-10-13"], "close": [10.1]})
    quarantined_paths = []
    for reason in ("first terminal confirmation", "second terminal confirmation"):
        _write_parquet(payload, output_path)
        quarantined_paths.append(
            yahoo._quarantine_unverified_yahoo_file(
                output_dir=output_dir,
                record=record,
                original_path=output_path,
                precheck_status="schema_mismatch",
                reason=reason,
            )
        )

    assert all(path is not None and path_exists(path) for path in quarantined_paths)
    assert quarantined_paths[0] != quarantined_paths[1]
    assert yahoo._sha256_file(quarantined_paths[0]) == yahoo._sha256_file(
        quarantined_paths[1]
    )
    journal = (
        output_dir
        / "quarantine"
        / "unverified_yahoo"
        / "events.jsonl"
    )
    events = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
    assert [event["reason"] for event in events] == [
        "first terminal confirmation",
        "second terminal confirmation",
    ]
    assert [event["quarantine_path"] for event in events] == [
        str(quarantined_paths[0]),
        str(quarantined_paths[1]),
    ]


def test_terminal_unavailable_keeps_valid_metadata_history_active(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2330_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-06-10"],
                "open": [100.0],
                "max": [102.0],
                "min": [99.0],
                "close": [101.0],
                "adjclose": [101.0],
                "Trading_Volume": [1000],
            }
        ),
        output_path,
        asset_class="tw_stocks",
        requested_start_date="2000-01-01",
        requested_end_date="2026-06-11",
    )
    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    check = yahoo.RepairCheck(
        record=record,
        status="stale",
        output_path=output_path,
        first_date="2000-01-04",
        last_date="2026-06-10",
        repair_start_date="2026-06-03",
    )
    result = yahoo.DownloadResult(
        asset_class="tw_stocks",
        code="2330",
        yahoo_symbol="2330.TW",
        market="tw_stocks",
        status="failed",
        rows=0,
        output_path=None,
        message="2330.TW: unavailable or delisted",
    )

    transformed = yahoo._transform_repair_result(
        result,
        check,
        output_dir=output_dir,
    )

    assert transformed.status == "not_found"
    assert path_exists(output_path)
    assert not path_exists(output_dir / "quarantine")


def test_post_repair_coverage_excludes_quarantined_terminal_history(tmp_path):
    quarantined_active_path = tmp_path / "2833_features.parquet"
    retained_active_path = tmp_path / "2330_features.parquet"
    retained_active_path.write_bytes(b"active verified parquet placeholder")
    checks = [
        yahoo.RepairCheck(
            record=yahoo.SymbolRecord("2833", "old bank", "tw_stocks", "2833.TW"),
            status="historical_start_unverified",
            output_path=quarantined_active_path,
            first_date="2000-01-04",
            last_date="2015-10-13",
            repair_start_date="2000-01-01",
        ),
        yahoo.RepairCheck(
            record=yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW"),
            status="stale",
            output_path=retained_active_path,
            first_date="2001-01-02",
            last_date="2026-06-10",
            repair_start_date="2026-06-03",
        ),
    ]
    results = [
        yahoo.DownloadResult(
            asset_class="tw_stocks",
            code="2833",
            yahoo_symbol="2833.TW",
            market="tw_stocks",
            status="not_found",
            rows=0,
            output_path=None,
        ),
        yahoo.DownloadResult(
            asset_class="tw_stocks",
            code="2330",
            yahoo_symbol="2330.TW",
            market="tw_stocks",
            status="not_found",
            rows=0,
            output_path=None,
        ),
    ]

    summary = yahoo._summarize_post_repair_coverage(
        checks,
        results,
        "2026-06-11",
    )

    assert summary == ("2001-01-02", "2026-06-10", 1, 1)


def test_repair_plan_marks_wrong_yahoo_source_metadata_invalid(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2330_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-06-11"],
                "open": [100.0],
                "max": [102.0],
                "min": [99.0],
                "close": [101.0],
                "adjclose": [101.0],
                "Trading_Volume": [1000],
            }
        ),
        output_path,
        asset_class="tw_stocks",
        requested_start_date="2000-01-01",
        requested_end_date="2026-06-11",
        source="legacy_unknown",
    )
    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")

    checks = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path),
        [record],
        output_dir,
    )

    assert [
        (check.status, check.repair_start_date, check.merge_existing)
        for check in checks
    ] == [("metadata_invalid", "2000-01-01", False)]
    assert "expected='yahoo'" in str(checks[0].message)


def test_yahoo_forex_ignores_orphan_frankfurter_parquets(tmp_path, monkeypatch):
    output_dir = tmp_path / "forex"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "EURUSD", "name": "EURUSD", "market": "forex", "yahoo_symbol": "EURUSD=X"},
        ]
    ).write_csv(output_dir / "symbols.csv")
    (output_dir / "AUDBRL_features.parquet").write_text("placeholder", encoding="utf-8")

    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda asset_class: [])
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda asset_class: [])

    args = _base_args(tmp_path, asset="forex", output_root=str(tmp_path), daily_discover_symbols=False)
    resolution = yahoo._resolve_symbol_resolution("forex", args)

    assert [record.code for record in resolution.scheduled_records] == ["EURUSD"]
    assert [record.code for record in resolution.manifest_records] == ["EURUSD"]


def test_normalize_preserves_zero_volume_for_stock_like_assets():
    frame = pl.DataFrame(
        {
            "Date": ["2026-06-10", "2026-06-11"],
            "Open": [10.0, 10.5],
            "High": [11.0, 11.0],
            "Low": [9.5, 10.0],
            "Close": [10.5, 10.2],
            "Adj Close": [10.5, 10.2],
            "Volume": [0, 0],
        }
    )

    normalized = yahoo._normalize_download_frame(frame, keep_zero_volume=True)

    assert "Trading_Volume" in normalized.columns
    assert normalized["Trading_Volume"].to_list() == [0.0, 0.0]


def test_daily_normalization_deduplicates_wall_clock_variants_of_one_session():
    frame = pl.DataFrame(
        {
            "Date": ["2018-07-03 00:00:00", "2018-07-03 13:30:00"],
            "Open": [13.8, 13.8],
            "High": [13.8, 13.8],
            "Low": [13.8, 13.8],
            "Close": [13.8, 13.8],
            "Adj Close": [13.8, 13.8],
            "Volume": [0, 0],
        }
    )

    normalized = yahoo._normalize_download_frame(frame, daily=True)

    assert normalized.height == 1
    assert normalized["date"].dt.date().to_list() == [datetime(2018, 7, 3).date()]


def test_normalize_can_drop_zero_volume_for_assets_without_meaningful_volume():
    frame = pl.DataFrame(
        {
            "Date": ["2026-06-10", "2026-06-11"],
            "Open": [1.1, 1.2],
            "High": [1.2, 1.3],
            "Low": [1.0, 1.1],
            "Close": [1.15, 1.25],
            "Adj Close": [1.15, 1.25],
            "Volume": [0, 0],
        }
    )

    normalized = yahoo._normalize_download_frame(frame, keep_zero_volume=False)

    assert "Trading_Volume" not in normalized.columns


@pytest.mark.parametrize("mode", ["daily-update", "incremental", "repair"])
@pytest.mark.parametrize("volume", [None, [0.0, 0.0], [100.0, 200.0]])
def test_forex_writer_and_repair_share_optional_volume_contract(tmp_path, mode, volume):
    frame = pl.DataFrame({
        "date": ["2026-06-10", "2026-06-11"],
        "open": [1.1, 1.2], "max": [1.2, 1.3], "min": [1.0, 1.1],
        "close": [1.15, 1.25], "adjclose": [1.15, 1.25],
    })
    if volume is not None:
        frame = frame.with_columns(pl.Series("Trading_Volume", volume))
    path = tmp_path / "EURUSD_features.parquet"
    yahoo._write_feature_parquet_atomic(
        frame, path, asset_class="forex",
        requested_start_date="2000-01-01", requested_end_date="2026-06-11",
    )
    before = resolve_source(path).read_bytes()
    record = yahoo.SymbolRecord("EURUSD", "EUR/USD", "forex", "EURUSD=X")
    checks = yahoo._resolve_repair_plan(
        "forex", _base_args(tmp_path, asset="forex", mode=mode), [record], tmp_path,
    )
    assert [(c.status, c.repair_start_date) for c in checks] == [("current", None)]
    assert resolve_source(path).read_bytes() == before
    written = yahoo._read_parquet_frame(path)
    assert ("Trading_Volume" in written.columns) == (volume == [100.0, 200.0])
    assert written["close"].to_list() == [1.15, 1.25]
    metadata = pq.read_metadata(path).metadata
    assert metadata[yahoo.PARQUET_META_ACQUISITION_VERSION_KEY] == b"2"
    assert metadata[yahoo.PARQUET_META_ACQUISITION_FINGERPRINT_KEY].decode() == (
        yahoo.acquisition_contract("forex")["fingerprint"]
    )


def test_forex_stale_prices_get_incremental_merge_not_full_schema_repair(tmp_path):
    frame = pl.DataFrame({
        "date": ["2026-06-10"], "open": [1.1], "max": [1.2],
        "min": [1.0], "close": [1.15], "adjclose": [1.15],
    })
    path = tmp_path / "EURUSD_features.parquet"
    yahoo._write_feature_parquet_atomic(
        frame, path, asset_class="forex",
        requested_start_date="2000-01-01", requested_end_date="2026-06-10",
    )
    checks = yahoo._resolve_repair_plan(
        "forex", _base_args(tmp_path, asset="forex"),
        [yahoo.SymbolRecord("EURUSD", "EUR/USD", "forex", "EURUSD=X")], tmp_path,
    )
    assert [(c.status, c.repair_start_date, c.merge_existing) for c in checks] == [
        ("stale", "2026-06-03", True),
    ]


@pytest.mark.parametrize("asset", ["tw_stocks", "us_stocks", "crypto"])
def test_non_forex_repair_still_requires_volume(tmp_path, asset):
    frame = pl.DataFrame({
        "date": ["2026-06-11"], "open": [10.0], "max": [11.0],
        "min": [9.0], "close": [10.5], "adjclose": [10.5],
    })
    yahoo._write_feature_parquet_atomic(
        frame, tmp_path / "TEST_features.parquet", asset_class=asset,
        requested_start_date="2000-01-01", requested_end_date="2026-06-11",
    )
    checks = yahoo._resolve_repair_plan(
        asset, _base_args(tmp_path, asset=asset),
        [yahoo.SymbolRecord("TEST", "Test", asset, "TEST")], tmp_path,
    )
    assert [(c.status, c.merge_existing) for c in checks] == [("schema_mismatch", False)]
    assert checks[0].message == "missing_required_columns=Trading_Volume"


@pytest.mark.parametrize("source", ["cboe", "legacy_unknown"])
def test_optional_forex_volume_does_not_waive_source_metadata(tmp_path, source):
    frame = pl.DataFrame({
        "date": ["2026-06-11"], "open": [1.1], "max": [1.2],
        "min": [1.0], "close": [1.15], "adjclose": [1.15],
    })
    path = tmp_path / "EURUSD_features.parquet"
    yahoo._write_feature_parquet_atomic(
        frame, path, asset_class="forex", source=source,
        requested_start_date="2000-01-01", requested_end_date="2026-06-11",
    )
    before = resolve_source(path).read_bytes()
    checks = yahoo._resolve_repair_plan(
        "forex", _base_args(tmp_path, asset="forex"),
        [yahoo.SymbolRecord("EURUSD", "EUR/USD", "forex", "EURUSD=X")], tmp_path,
    )
    assert [(c.status, c.merge_existing) for c in checks] == [("metadata_invalid", False)]
    assert source in checks[0].message
    assert resolve_source(path).read_bytes() == before
    assert yahoo.PARQUET_META_ACQUISITION_FINGERPRINT_KEY not in pq.read_metadata(path).metadata


def test_yahoo_acquisition_contract_is_asset_scoped_and_deterministic():
    forex = yahoo.acquisition_contract("forex")
    stock = yahoo.acquisition_contract("us_stocks")
    assert forex["version"] == 2 and forex["price_schema_version"] == 1
    assert "Trading_Volume" not in forex["required_columns"]
    assert "Trading_Volume" in stock["required_columns"]
    assert forex["fingerprint"] != stock["fingerprint"]
    assert yahoo.acquisition_contract("forex") == forex
    forex["required_columns"].append("mutated")
    assert "mutated" not in yahoo.acquisition_contract("forex")["required_columns"]
    with pytest.raises(ValueError, match="Unknown Yahoo asset class"):
        yahoo.acquisition_contract("unknown")


def test_daily_resolution_marks_cached_active_symbol_as_delisted(tmp_path, monkeypatch):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "OLDC", "name": "Old Champion Corp. - Common Stock", "market": "us_stocks", "yahoo_symbol": "OLDC"},
        ]
    ).write_csv(output_dir / "symbols.csv")
    (output_dir / "OLDC_features.parquet").write_text("placeholder", encoding="utf-8")

    monkeypatch.setattr(yahoo, "_records_from_defaults", lambda asset_class: [])
    monkeypatch.setattr(yahoo, "_load_repo_symbol_fallback", lambda asset_class: [])
    monkeypatch.setattr(
        yahoo,
        "_discover_daily_stock_records",
        lambda asset_class, args, cached: [
            yahoo.SymbolRecord("OLDC_DL", "Old Champion Corp. - Common Stock", "us_delisted", "OLDC"),
        ],
    )

    resolution = yahoo._resolve_symbol_resolution("us_stocks", _base_args(tmp_path, asset="us_stocks"))

    assert [(record.code, record.market, record.yahoo_symbol) for record in resolution.scheduled_records] == [
        ("OLDC", "us_delisted", "OLDC"),
    ]
    assert [(record.code, record.market, record.yahoo_symbol) for record in resolution.manifest_records] == [
        ("OLDC", "us_delisted", "OLDC"),
    ]


def test_cached_us_archive_manifest_symbol_uses_base_yahoo_symbol(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    pl.DataFrame(
        [
            {"code": "ACCU_DL", "name": "ACCU_DL", "market": "us_stocks", "yahoo_symbol": "ACCU_DL"},
        ]
    ).write_csv(output_dir / "symbols.csv")

    records = yahoo._resolve_cached_manifest(output_dir, "us_stocks")

    assert [(record.code, record.market, record.yahoo_symbol) for record in records] == [
        ("ACCU_DL", "us_delisted", "ACCU"),
    ]


def test_local_us_archive_file_symbol_uses_base_yahoo_symbol(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    (output_dir / "ACCU_DL_features.parquet").write_text("placeholder", encoding="utf-8")

    records = yahoo._load_local_tracked_records("us_stocks", output_dir, cached=[])

    assert [(record.code, record.market, record.yahoo_symbol) for record in records] == [
        ("ACCU_DL", "us_delisted", "ACCU"),
    ]


def test_repair_plan_removes_delisted_file_without_usable_history(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    output_path = output_dir / "OLDW_features.parquet"
    _write_parquet(pl.DataFrame({"close": [1.0]}), output_path)

    record = yahoo.SymbolRecord("OLDW", "old warrant", "us_delisted", "OLDW")
    checks = yahoo._resolve_repair_plan("us_stocks", _base_args(tmp_path, asset="us_stocks"), [record], output_dir)

    assert [(check.record.code, check.status, check.repair_start_date) for check in checks] == [
        ("OLDW", "delisted_removed", None),
    ]
    assert not path_exists(output_path)
    assert (output_dir / "yahoo_blacklist.txt").read_text(encoding="utf-8").strip() == "OLDW"
    quarantine_dir = output_dir / "quarantine" / "unverified_yahoo"
    quarantined = list(quarantine_dir.glob("OLDW_features.*.parquet"))
    assert len(quarantined) == 1
    assert pl.read_parquet(quarantined[0]).to_dicts() == [{"close": 1.0}]
    events = [
        json.loads(line)
        for line in (quarantine_dir / "events.jsonl").read_text(
            encoding="utf-8"
        ).splitlines()
    ]
    assert [(event["code"], event["precheck_status"]) for event in events] == [
        ("OLDW", "delisted_no_history")
    ]


def test_repair_plan_keeps_delisted_file_with_history_without_refetch(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    output_path = output_dir / "OLDW_features.parquet"
    _write_parquet(pl.DataFrame(
        {
            "date": ["2026-01-01", "2026-01-02"],
            "open": [1.0, 1.1],
            "max": [1.2, 1.2],
            "min": [0.9, 1.0],
            "close": [1.1, 1.0],
            "adjclose": [1.1, 1.0],
            "Trading_Volume": [100, 0],
        }
    ), output_path)

    record = yahoo.SymbolRecord("OLDW", "old warrant", "us_delisted", "OLDW")
    checks = yahoo._resolve_repair_plan("us_stocks", _base_args(tmp_path, asset="us_stocks"), [record], output_dir)

    assert [(check.record.code, check.status, check.repair_start_date) for check in checks] == [
        ("OLDW", "delisted_skip", None),
    ]
    assert path_exists(output_path)


def test_repair_plan_removes_delisted_schema_mismatch_file(tmp_path):
    output_dir = tmp_path / "us_stocks"
    output_dir.mkdir()
    output_path = output_dir / "OLDW_features.parquet"
    _write_parquet(
        pl.DataFrame(
            {
                "date": ["2026-01-01", "2026-01-02"],
                "open": [1.0, 1.1],
                "max": [1.2, 1.2],
                "min": [0.9, 1.0],
                "close": [1.1, 1.0],
                "adjclose": [1.1, 1.0],
            }
        ),
        output_path,
    )

    record = yahoo.SymbolRecord("OLDW", "old warrant", "us_delisted", "OLDW")
    checks = yahoo._resolve_repair_plan("us_stocks", _base_args(tmp_path, asset="us_stocks"), [record], output_dir)

    assert [(check.record.code, check.status, check.repair_start_date) for check in checks] == [
        ("OLDW", "delisted_removed", None),
    ]
    assert not path_exists(output_path)


def test_daily_repair_plan_treats_weekend_stock_target_as_current(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2330_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-06-11", "2026-06-12"],
                "open": [100.0, 101.0],
                "max": [102.0, 103.0],
                "min": [99.0, 100.0],
                "close": [101.0, 102.0],
                "adjclose": [101.0, 102.0],
                "Trading_Volume": [1000, 1100],
            }
        ),
        output_path,
        asset_class="tw_stocks",
        requested_start_date="2000-01-01",
        requested_end_date="2026-06-12",
    )

    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    checks = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path, end_date="2026-06-14"),
        [record],
        output_dir,
    )

    assert [(check.status, check.last_date, check.repair_start_date) for check in checks] == [
        ("current", "2026-06-12", None),
    ]


@pytest.mark.parametrize("mode", ["daily-update", "repair"])
def test_repair_plan_uses_checked_through_metadata_to_avoid_same_day_refetch(
    tmp_path,
    mode,
):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2330_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-06-11", "2026-06-12"],
                "open": [100.0, 101.0],
                "max": [102.0, 103.0],
                "min": [99.0, 100.0],
                "close": [101.0, 102.0],
                "adjclose": [101.0, 102.0],
                "Trading_Volume": [1000, 1100],
            }
        ),
        output_path,
        asset_class="tw_stocks",
        requested_start_date="2000-01-01",
        requested_end_date="2026-06-15",
    )

    info = yahoo._load_existing_file_info(output_path)
    assert info.checked_through_date == "2026-06-15"
    assert info.requested_start_date == "2000-01-01"

    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    checks = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path, mode=mode, end_date="2026-06-15"),
        [record],
        output_dir,
    )

    assert [(check.status, check.last_date, check.checked_through_date, check.repair_start_date) for check in checks] == [
        ("current", "2026-06-12", "2026-06-15", None),
    ]


def test_repair_plan_backfills_when_historical_start_was_never_checked(tmp_path):
    output_dir = tmp_path / "tw_stocks"
    output_dir.mkdir()
    output_path = output_dir / "2330_features.parquet"
    yahoo._write_feature_parquet_atomic(
        pl.DataFrame(
            {
                "date": ["2026-06-11"],
                "open": [100.0],
                "max": [102.0],
                "min": [99.0],
                "close": [101.0],
                "adjclose": [101.0],
                "Trading_Volume": [1000],
            }
        ),
        output_path,
        asset_class="tw_stocks",
        requested_end_date="2026-06-11",
    )

    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    checks = yahoo._resolve_repair_plan(
        "tw_stocks",
        _base_args(tmp_path),
        [record],
        output_dir,
    )

    assert [(check.status, check.repair_start_date, check.merge_existing) for check in checks] == [
        ("historical_start_unverified", "2000-01-01", True),
    ]


def test_chart_transport_failure_falls_back_under_same_provider_limit(tmp_path, monkeypatch):
    class RecordingLimiter:
        def __init__(self) -> None:
            self.wait_calls = 0
            self.deferred: list[float] = []

        def wait(self) -> None:
            self.wait_calls += 1

        def defer(self, seconds: float) -> None:
            self.deferred.append(seconds)

    def service_unavailable(**kwargs):
        raise HTTPError(kwargs["symbol"], 503, "Service Unavailable", None, None)

    fallback_calls = []

    def yfinance_fallback(**kwargs):
        fallback_calls.append(kwargs["symbol"])
        return pl.DataFrame(
            {
                "Date": ["2000-01-04"],
                "Open": [100.0],
                "High": [101.0],
                "Low": [99.0],
                "Close": [100.0],
                "Adj Close": [50.0],
                "Volume": [1000.0],
            }
        )

    monkeypatch.setattr(yahoo, "_download_yahoo_chart_frame", service_unavailable)
    monkeypatch.setattr(yahoo, "_download_yfinance_frame", yfinance_fallback)
    record = yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW")
    limiter = RecordingLimiter()

    result = yahoo._download_symbol(
        "tw_stocks",
        record,
        tmp_path,
        "2000-01-01",
        "2000-01-10",
        retries=0,
        refresh=True,
        request_rate_limiter=limiter,
    )

    assert result.status == "updated"
    assert fallback_calls == ["2330.TW"]
    assert limiter.wait_calls == 2
    assert limiter.deferred == []
    info = yahoo._load_existing_file_info(tmp_path / "2330_features.parquet")
    assert info.requested_start_date == "2000-01-01"


def test_yfinance_fallback_surfaces_errors_in_single_symbol_history(monkeypatch):
    import pandas as pd
    import yfinance as yf

    calls = []

    class FakeTicker:
        def __init__(self, symbol, session=None):
            assert symbol == "2330.TW"
            assert session is None

        def history(self, **kwargs):
            calls.append(kwargs)
            return pd.DataFrame(
                {
                    "Open": [100.0],
                    "High": [101.0],
                    "Low": [99.0],
                    "Close": [100.0],
                    "Volume": [1000.0],
                },
                index=pd.DatetimeIndex(["2000-01-04"], name="Date"),
            )

    monkeypatch.setattr(yf, "Ticker", FakeTicker)

    frame = yahoo._download_yfinance_frame(
        symbol="2330.TW",
        start_date="2000-01-01",
        end_date_exclusive="2000-01-11",
        interval="1d",
        timeout=20,
    )

    assert frame.height == 1
    debug = getattr(getattr(yf, "config", None), "debug", None)
    if hasattr(debug, "hide_exceptions"):
        assert debug.hide_exceptions is False
        assert "raise_errors" not in calls[0]
    else:
        assert calls[0]["raise_errors"] is True
    assert calls[0]["actions"] is True


def test_chart_daily_uses_exchange_local_date_and_aligns_events(monkeypatch):
    bar_timestamp = int(
        datetime(2026, 7, 9, 16, 0, tzinfo=timezone.utc).timestamp()
    )
    event_timestamp = int(
        datetime(2026, 7, 10, 5, 0, tzinfo=timezone.utc).timestamp()
    )
    payload = _yahoo_chart_payload(
        bar_timestamp,
        meta={
            "exchangeTimezoneName": "Asia/Taipei",
            # Deliberately wrong so the test proves ZoneInfo takes precedence.
            "gmtoffset": 0,
        },
        events={
            "dividends": {
                str(event_timestamp): {
                    "date": event_timestamp,
                    "amount": 1.25,
                }
            },
            "splits": {
                str(event_timestamp): {
                    "date": event_timestamp,
                    "numerator": 2.0,
                    "denominator": 1.0,
                }
            },
        },
    )
    monkeypatch.setattr(
        yahoo,
        "_http_get_text",
        lambda *_args, **_kwargs: json.dumps(payload),
    )

    frame = yahoo._download_yahoo_chart_frame(
        symbol="2301.TW",
        start_date="2026-07-09",
        end_date_exclusive="2026-07-11",
        interval="1d",
    )

    row = frame.row(0, named=True)
    assert row["Date"] == datetime(2026, 7, 10)
    assert row["Dividends"] == 1.25
    assert row["Stock Splits"] == 2.0


def test_chart_daily_falls_back_to_gmtoffset_when_zone_name_is_invalid(
    monkeypatch,
):
    timestamp = int(
        datetime(2026, 7, 9, 16, 0, tzinfo=timezone.utc).timestamp()
    )
    payload = _yahoo_chart_payload(
        timestamp,
        meta={
            "exchangeTimezoneName": "Invalid/ExchangeZone",
            "gmtoffset": 8 * 60 * 60,
        },
    )
    monkeypatch.setattr(
        yahoo,
        "_http_get_text",
        lambda *_args, **_kwargs: json.dumps(payload),
    )

    frame = yahoo._download_yahoo_chart_frame(
        symbol="2301.TW",
        start_date="2026-07-09",
        end_date_exclusive="2026-07-11",
        interval="1d",
    )

    assert frame["Date"].to_list() == [datetime(2026, 7, 10)]


def test_chart_daily_without_timezone_meta_falls_back_to_utc(monkeypatch):
    timestamp = int(
        datetime(2026, 7, 10, 5, 30, tzinfo=timezone.utc).timestamp()
    )
    payload = _yahoo_chart_payload(timestamp)
    monkeypatch.setattr(
        yahoo,
        "_http_get_text",
        lambda *_args, **_kwargs: json.dumps(payload),
    )

    frame = yahoo._download_yahoo_chart_frame(
        symbol="UNKNOWN",
        start_date="2026-07-10",
        end_date_exclusive="2026-07-11",
        interval="1d",
    )

    assert frame["Date"].to_list() == [datetime(2026, 7, 10)]


def test_chart_intraday_preserves_exchange_local_time(monkeypatch):
    timestamp = int(
        datetime(2026, 7, 10, 1, 15, tzinfo=timezone.utc).timestamp()
    )
    payload = _yahoo_chart_payload(
        timestamp,
        meta={"exchangeTimezoneName": "Asia/Taipei", "gmtoffset": 0},
    )
    monkeypatch.setattr(
        yahoo,
        "_http_get_text",
        lambda *_args, **_kwargs: json.dumps(payload),
    )

    frame = yahoo._download_yahoo_chart_frame(
        symbol="BTC-USD",
        start_date="2026-07-10",
        end_date_exclusive="2026-07-11",
        interval="15m",
    )

    assert frame["Datetime"].to_list() == [datetime(2026, 7, 10, 9, 15)]


def test_tw_delisted_valid_empty_history_is_terminal_without_retry(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(yahoo, "_YAHOO_CHART_DISABLED_UNTIL", 0.0)
    chart_calls: list[str] = []

    def empty_chart(**kwargs):
        chart_calls.append(kwargs["symbol"])
        return pl.DataFrame()

    monkeypatch.setattr(yahoo, "_download_yahoo_chart_frame", empty_chart)
    monkeypatch.setattr(
        yahoo,
        "_download_yfinance_frame",
        lambda **_kwargs: pytest.fail("a valid chart response must not use fallback"),
    )
    monkeypatch.setattr(
        yahoo.time,
        "sleep",
        lambda _seconds: pytest.fail("a terminal delisted empty must not retry"),
    )
    blacklist: set[str] = set()
    blacklist_path = tmp_path / "yahoo_blacklist.txt"

    result = yahoo._download_symbol(
        "tw_stocks",
        yahoo.SymbolRecord("1111_TW", "old stock", "tw_delisted", "1111.TW"),
        tmp_path,
        "2000-01-01",
        "2026-06-11",
        retries=3,
        refresh=True,
        blacklist_symbols=blacklist,
        blacklist_path=blacklist_path,
    )

    assert result.status == "failed"
    assert chart_calls == ["1111.TW"]
    assert yahoo._captured_indicates_unavailable((result.message or "").lower())
    assert "valid empty history" in (result.message or "")
    assert blacklist == {"1111.TW"}
    assert blacklist_path.read_text(encoding="utf-8") == "1111.TW\n"


def test_active_tw_valid_empty_history_remains_fail_closed_and_retries(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(yahoo, "_YAHOO_CHART_DISABLED_UNTIL", 0.0)
    chart_calls: list[str] = []
    sleep_calls: list[float] = []

    def empty_chart(**kwargs):
        chart_calls.append(kwargs["symbol"])
        return pl.DataFrame()

    monkeypatch.setattr(yahoo, "_download_yahoo_chart_frame", empty_chart)
    monkeypatch.setattr(yahoo.time, "sleep", sleep_calls.append)

    result = yahoo._download_symbol(
        "tw_stocks",
        yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW"),
        tmp_path,
        "2000-01-01",
        "2026-06-11",
        retries=2,
        refresh=True,
    )

    assert result.status == "failed"
    assert chart_calls == ["2330.TW", "2330.TW", "2330.TW"]
    assert sleep_calls == [0.8, 1.6]
    assert "Yahoo returned no rows" in (result.message or "")
    assert not yahoo._captured_indicates_unavailable((result.message or "").lower())


def test_chart_rate_limit_defers_globally_before_successful_fallback(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(yahoo, "_YAHOO_CHART_DISABLED_UNTIL", 0.0)
    class RecordingLimiter:
        def __init__(self) -> None:
            self.wait_calls = 0
            self.deferred: list[float] = []

        def wait(self) -> None:
            self.wait_calls += 1

        def defer(self, seconds: float) -> None:
            self.deferred.append(seconds)

    def chart(**kwargs):
        raise HTTPError(kwargs["symbol"], 429, "Too Many Requests", None, None)

    def fallback(**_kwargs):
        return pl.DataFrame(
            {
                "Date": ["2000-01-04"],
                "Open": [100.0],
                "High": [101.0],
                "Low": [99.0],
                "Close": [100.0],
                "Adj Close": [50.0],
                "Volume": [1000.0],
            }
        )

    monkeypatch.setattr(yahoo, "_download_yahoo_chart_frame", chart)
    monkeypatch.setattr(yahoo, "_download_yfinance_frame", fallback)
    limiter = RecordingLimiter()

    result = yahoo._download_symbol(
        "tw_stocks",
        yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW"),
        tmp_path,
        "2000-01-01",
        "2000-01-10",
        retries=0,
        refresh=True,
        request_rate_limiter=limiter,
    )

    assert result.status == "updated"
    assert limiter.wait_calls == 2
    assert limiter.deferred == [5.0]
    assert yahoo._yahoo_chart_route_available() is False


def test_chart_rate_limit_does_not_certify_empty_fallback_as_delisted(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(yahoo, "_YAHOO_CHART_DISABLED_UNTIL", 0.0)
    class RecordingLimiter:
        def __init__(self) -> None:
            self.wait_calls = 0
            self.deferred: list[float] = []

        def wait(self) -> None:
            self.wait_calls += 1

        def defer(self, seconds: float) -> None:
            self.deferred.append(seconds)

    def rate_limited(**kwargs):
        raise HTTPError(kwargs["symbol"], 429, "Too Many Requests", None, None)

    def false_delisted(**_kwargs):
        print("possibly delisted; no timezone found")
        return pl.DataFrame()

    monkeypatch.setattr(yahoo, "_download_yahoo_chart_frame", rate_limited)
    monkeypatch.setattr(yahoo, "_download_yfinance_frame", false_delisted)
    limiter = RecordingLimiter()
    blacklist: set[str] = set()

    result = yahoo._download_symbol(
        "tw_stocks",
        yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW"),
        tmp_path,
        "2000-01-01",
        "2000-01-10",
        retries=0,
        refresh=True,
        blacklist_symbols=blacklist,
        request_rate_limiter=limiter,
    )

    assert result.status == "failed"
    assert "429" in str(result.message)
    assert blacklist == set()
    assert limiter.wait_calls == 2
    assert limiter.deferred == [5.0]


def test_chart_circuit_breaker_routes_next_request_directly_to_yfinance(
    tmp_path,
    monkeypatch,
):
    class RecordingLimiter:
        def __init__(self) -> None:
            self.wait_calls = 0

        def wait(self) -> None:
            self.wait_calls += 1

        def defer(self, _seconds: float) -> None:
            pytest.fail("an already-open chart circuit must not add another defer")

    monkeypatch.setattr(
        yahoo,
        "_YAHOO_CHART_DISABLED_UNTIL",
        yahoo.time.monotonic() + 60.0,
    )
    monkeypatch.setattr(
        yahoo,
        "_download_yahoo_chart_frame",
        lambda **_kwargs: pytest.fail("open chart circuit must skip the chart route"),
    )
    monkeypatch.setattr(
        yahoo,
        "_download_yfinance_frame",
        lambda **_kwargs: pl.DataFrame(
            {
                "Date": ["2000-01-04"],
                "Open": [100.0],
                "High": [101.0],
                "Low": [99.0],
                "Close": [100.0],
                "Adj Close": [50.0],
                "Volume": [1000.0],
            }
        ),
    )
    limiter = RecordingLimiter()

    result = yahoo._download_symbol(
        "tw_stocks",
        yahoo.SymbolRecord("2330", "TSMC", "tw_stocks", "2330.TW"),
        tmp_path,
        "2000-01-01",
        "2000-01-10",
        retries=0,
        refresh=True,
        request_rate_limiter=limiter,
    )

    assert result.status == "updated"
    assert limiter.wait_calls == 1
