from __future__ import annotations

from scripts.download_taifex_openapi_catalog import (
    _json_rows,
    _parse_structured_content,
    _slug,
)


def test_openapi_slug_is_stable_and_filesystem_safe() -> None:
    assert _slug("/DailyOptionsDelta") == "daily_options_delta"
    assert _slug("/va01") == "va01"


def test_openapi_rows_preserve_nested_values_as_json() -> None:
    rows = _json_rows([{"Date": "2026/09/01", "nested": {"b": 2, "a": 1}}])
    assert rows == [
        {"Date": "2026/09/01", "nested": '{"a":1,"b":2}'}
    ]


def test_openapi_parser_accepts_octet_stream_csv_with_utf8_bom() -> None:
    content = "\ufeff日期,商品代碼\n2026/09/01,TX\n".encode()
    payload, payload_format = _parse_structured_content(
        content, "application/octet-stream"
    )

    assert payload_format == "csv"
    assert payload == [{"日期": "2026/09/01", "商品代碼": "TX"}]


def test_openapi_accepts_big5_csv_and_rejects_html():
    import pytest
    raw = "商品,日期\r\n利率,2026/11/25\r\n".encode("cp950")
    rows, kind = _parse_structured_content(raw, "application/octet-stream")
    assert kind == "csv" and rows == [{"商品": "利率", "日期": "2026/11/25"}]
    with pytest.raises(ValueError):
        _parse_structured_content(b"<html>report,missing</html>", "text/html")


def test_finite_endpoint_reuses_acquisition_after_working_storage_deferred(tmp_path, monkeypatch):
    from datetime import date
    import pytest
    from scripts import download_taifex_openapi_catalog as catalog

    day = date(2026, 12, 9)
    item = b'[{"Date":"20261208","Contract":"TX"}]'
    stamp = "2026-12-08T22:02:00+00:00"
    calls = []
    def fetch(*args, **kwargs):
        calls.append(args[2])
        return item, [{"Date": "20261208", "Contract": "TX"}], stamp, {"content-type": "application/json"}, "json"

    def deferred(*args, **kwargs):
        raise RuntimeError("provider_working_source_capacity_deferred")

    monkeypatch.setattr(catalog, "_fetch_structured", fetch)
    with monkeypatch.context() as capacity:
        capacity.setattr(catalog, "_atomic_write_parquet", deferred)
        with pytest.raises(RuntimeError, match="capacity_deferred"):
            catalog._capture_missing_endpoint(tmp_path, day, "/Example", None, None, 1, finite=True)
    received = catalog._capture_missing_endpoint(tmp_path, day, "/Example", None, None, 1, finite=True)
    assert received["captured_at_utc"] == stamp and received["response_sha256"] == catalog._sha256_bytes(item)
    assert catalog._capture_missing_endpoint(tmp_path, day, "/Example", None, None, 1, finite=True) == received
    assert calls == ["/Example"]
    assert catalog._valid_receipt(tmp_path, day, "/Example") is None
    monkeypatch.setattr(catalog, "_fetch_structured", lambda *args, **kw: (
        b'[{"Date":"20261209"}]', [{"Date": "20261209"}], "2026-12-09T09:50:00+00:00", {}, "json"))
    full = catalog._capture_missing_endpoint(tmp_path, day, "/Example", None, None, 1)
    assert full["response_sha256"] != received["response_sha256"]
    assert catalog._valid_receipt(tmp_path, day, "/Example", finite=True) == received
    assert catalog._capture_missing_endpoint(tmp_path, day, "/Example", None, None, 1, finite=True) == full


def test_incremental_shard_receipt_and_crash_recovery_bind_observation(tmp_path):
    import json
    from datetime import date
    from scripts import download_taifex_openapi_catalog as catalog

    day, stamp, endpoint = date(2026, 11, 25), "2026-11-25T09:41:00+00:00", "/Test"
    data = [{"close": "123"}]
    raw = json.dumps(data).encode()
    receipt = catalog._persist(tmp_path, capture_date=day, endpoint=endpoint, content=raw, payload=data,
                               captured_at=stamp, headers={}, payload_format="json")
    assert catalog._valid_receipt(tmp_path, day, endpoint) == receipt
    assert tmp_path.joinpath(receipt["normalized_path"]).is_file()
    tmp_path.joinpath("receipts/openapi/2026-11-25/test.json").unlink()
    logical = tmp_path / "shards/openapi/test" / (receipt["response_sha256"] + ".parquet")
    failure = {"endpoint": endpoint, "error": f"[Errno 2] No such file or directory: '{logical}'"}
    old = dict(capture_date=str(day), captured_at_utc=stamp, catalog_endpoints=1, captured_endpoints=0,
               status="partial", failed_endpoints=[failure], delegated_endpoints={}, datasets=[])
    path = tmp_path / "manifests/openapi/2026-11-25.json"
    catalog._write_json(path, old)
    catalog._write_json(tmp_path / "openapi_latest.json", old)
    assert catalog.recover_local(tmp_path)["repaired_receipts"] == 1
    assert catalog._valid_receipt(tmp_path, day, endpoint)["captured_at_utc"] == stamp
    assert json.loads(path.read_bytes())["status"] == "complete"
    assert catalog.recover_local(tmp_path)["repaired_receipts"] == 0
    assert catalog._recover_saved_capture(tmp_path, date(2026, 11, 24), failure,
                                         catalog.datetime.fromisoformat(stamp)) is None
