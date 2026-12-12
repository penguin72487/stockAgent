"""Prevent avoidable MIS retries without weakening quote/late-response rules."""
from concurrent.futures import Future, ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse
import threading
import time

import numpy as np
import pytest
import requests

from stockagent.live import quote_provider as quotes
from test_tw_mis_transport import isolated_transport, install_session, response, row

_canonical_candidates = quotes._tw_mis_candidates


@pytest.mark.parametrize("status", [500, 504, 403, 429])
@pytest.mark.parametrize("own_success", [False, True])
def test_inflight_follower_keeps_original_failure_and_retry_after(monkeypatch, tmp_path, status, own_success):
    begun, borrowed, release = threading.Event(), threading.Event(), threading.Event()
    output, errors, calls = {}, [], []

    class ObservedFuture(Future):
        def result(self, *args, **kwargs):
            if not self.done():
                borrowed.set()
            return super().result(*args, **kwargs)

    def source(names, values, **kwargs):
        calls.append(names)
        if names == ["2454"]:
            return quotes.PriceSnapshot(prices=np.array([101.]), open_prices=np.array([100.]), source="fixture",
                available_mask=np.ones(1, dtype=bool), available_count=1, requested_count=1,
                transport_timing={"mis_source_call_id": "fixture-extra", "mis_request_count": 1,
                    "mis_failed_request_count": 0, "mis_http_error_statuses": [], "mis_requests": [{"http_status": 200}]})
        begun.set()
        assert release.wait(3)
        return quotes.PriceSnapshot(prices=values.copy(), source="twse_tpex:mis",
            available_mask=np.zeros(len(names), dtype=bool), available_count=0, requested_count=len(names),
            transport_timing={"mis_source_call_id": "fixture-source", "mis_request_count": 1,
                "mis_failed_request_count": 1, "mis_http_error_statuses": [status],
                "mis_response_statuses_on_failure": [status], "mis_http_retry_after_seconds": 120.,
                "mis_dispatch_stopped": True, "mis_dispatch_stop_reason": "source_http_refusal",
                "mis_unsubmitted_symbols": names[1:], "mis_failure_types": ["HTTPError"],
                "mis_error_chain_types": ["HTTPError"], "mis_requests": [{"http_status": status}]})

    monkeypatch.setattr(quotes, "Future", ObservedFuture)
    monkeypatch.setattr(quotes, "_TW_MIS_INFLIGHT", {})
    monkeypatch.setattr(quotes, "_fetch_tw_mis_last_prices", source)

    def fetch(label, names, fallback):
        try:
            output[label] = quotes.fetch_tw_mis_last_prices(names, np.asarray(fallback), parquet_root=tmp_path)
        except BaseException as error:
            errors.append(error)

    owner = threading.Thread(target=fetch, args=("owner", ["2330", "2317"], [99., 98.]))
    follower = threading.Thread(target=fetch, args=("follower", ["2317", "2454"] if own_success else ["2317"],
        [55., 66.] if own_success else [55.]))
    owner.start()
    try:
        assert begun.wait(1)
        follower.start()
        assert borrowed.wait(1)
    finally:
        release.set()
        owner.join(3)
        if follower.ident is not None:
            follower.join(3)
    assert not errors and not owner.is_alive() and not follower.is_alive()
    assert calls == ([["2330", "2317"], ["2454"]] if own_success else [["2330", "2317"]])
    snapshot = output["follower"]
    np.testing.assert_array_equal(snapshot.prices, [55., 101.] if own_success else [55.])
    assert snapshot.available_count == int(own_success)
    if own_success:
        np.testing.assert_array_equal(snapshot.open_prices, [np.nan, 100.])
    timing = snapshot.transport_timing
    assert timing["mis_http_error_statuses"] == [status]
    assert timing["mis_failed_request_count"] == 1
    assert timing["mis_request_count"] == 1 + int(own_success)
    assert timing["mis_http_retry_after_seconds"] == 120.
    assert timing["mis_dispatch_stopped"] is True
    assert timing["mis_unsubmitted_symbols"] == ["2317"]
    assert timing["mis_source_call_ids"] == (["fixture-source", "fixture-extra"] if own_success else ["fixture-source"])
    assert timing["mis_newly_requested_symbols"] == int(own_success)


@pytest.mark.parametrize("status", [500, 504, 403, 429])
def test_failed_single_symbol_prewarm_does_not_fan_out_the_whole_scope(monkeypatch, tmp_path, status):
    calls = []

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        denied = SimpleNamespace(status_code=status, headers={"Retry-After": "120"})
        raise requests.HTTPError("fixture upstream refusal", response=denied)

    install_session(monkeypatch, get)
    monkeypatch.setattr(quotes, "_TW_MIS_BOOTSTRAP_AT", 0.)
    symbols = [str(1000 + index) for index in range(160)]
    snapshot = quotes.fetch_tw_mis_last_prices(symbols, np.ones(160), parquet_root=tmp_path,
        max_parallel_requests=4, empty_chunk_retry_attempts=0)
    assert calls == ["tse_2330.tw"], "a failed single-symbol proof must not launch the full sweep"
    assert snapshot.available_count == 0
    assert snapshot.transport_timing["mis_http_error_statuses"] == [status]
    assert snapshot.transport_timing["mis_http_retry_after_seconds"] == 120.
    assert snapshot.transport_timing["mis_dispatch_stopped"] is True
    assert snapshot.transport_timing["mis_unsubmitted_symbols"] == symbols


def test_server_retry_after_applies_to_later_callers_and_forced_prewarm(monkeypatch, tmp_path):
    calls = []

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        raise requests.HTTPError("fixture retry later", response=SimpleNamespace(
            status_code=504, headers={"Retry-After": "120"}))

    install_session(monkeypatch, get)
    first = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    # A fresh client factory is not a different MIS origin or permission.
    install_session(monkeypatch, lambda *_: pytest.fail("Session replacement cannot bypass Retry-After"))
    second = quotes.fetch_tw_mis_last_prices(["2317"], np.ones(1), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert calls == ["tse_2330.tw"], "another model/caller must not bypass the server's pause"
    assert first.transport_timing["mis_request_count"] == 1
    timing = second.transport_timing
    assert timing["mis_request_count"] == timing["mis_failed_request_count"] == 0
    assert timing["mis_cached_failure_count"] == 1
    assert timing["mis_http_error_statuses"] == [504]
    assert 0 < timing["mis_http_retry_after_seconds"] <= 120
    with pytest.raises(RuntimeError) as caught:
        quotes.warm_tw_mis_quote_client(force=True)
    assert caught.value.opening_transport_timing["mis_prewarm_failure_reused"] is True
    assert calls == ["tse_2330.tw"]


def test_preprobe_data_gap_is_not_an_endpoint_outage(monkeypatch, tmp_path):
    calls = []

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        return response([row("1000")])  # The unrelated 2330 probe row is absent.

    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices(["1000"], np.ones(1), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0)
    assert calls == ["tse_2330.tw", "tse_1000.tw"]
    assert snapshot.available_count == 1 and not snapshot.transport_timing["mis_dispatch_stopped"]
    assert snapshot.transport_timing["mis_prewarm_failure"]["http_status"] == 200


def test_empty_symbol_placeholder_is_neither_no_first_trade_nor_zero_volume(monkeypatch, tmp_path):
    install_session(monkeypatch, lambda *_: response([{"c": "", "z": "-", "s": "-"}]))
    snapshot = quotes.fetch_tw_mis_last_prices(["00662"], np.array([99.]), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert snapshot.available_count == 0 and snapshot.prices[0] == 99.
    assert np.isnan(snapshot.open_prices).all() and np.isnan(snapshot.volumes).all()
    assert not quotes.tw_session_no_open_print_mask(snapshot).any()
    timing = snapshot.transport_timing
    assert timing["mis_failed_request_count"] == 0
    request = timing["mis_requests"][0]
    assert request["response_row_count"] == 1
    assert request["decoded_row_count"] == 0
    assert request["placeholder_row_count"] == 1
    assert request["missing_response_symbols"] == ["00662"]


def test_transport_readiness_cannot_reuse_a_different_session_factory(monkeypatch):
    calls = []

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        return response([row("2330")])

    install_session(monkeypatch, get)
    assert not quotes.warm_tw_mis_quote_client()["cache_hit"]
    assert quotes.warm_tw_mis_quote_client()["cache_hit"]
    install_session(monkeypatch, get)
    assert not quotes.warm_tw_mis_quote_client()["cache_hit"]
    assert calls == ["tse_2330.tw", "tse_2330.tw"]


def test_source_identity_is_unique_and_keeps_each_physical_request(monkeypatch, tmp_path):
    install_session(monkeypatch, lambda *_: response([row("2330")]))
    results = [quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None) for _ in range(2)]
    identities = [snapshot.transport_timing["mis_source_call_id"] for snapshot in results]
    assert len(set(identities)) == 2
    for snapshot, identity in zip(results, identities):
        assert snapshot.transport_timing["mis_requests"][0]["source_call_id"] == identity


def test_forced_prewarm_replaces_only_idle_worker_connection(monkeypatch, tmp_path):
    active, release = threading.Event(), threading.Event()
    calls, closed, created, output = [], [], [], []

    class Session:
        def __init__(self):
            self.identity = len(created)
            created.append(self)
            self.headers = {}
            self.cookies = requests.cookies.RequestsCookieJar()

        def get(self, *_args, **_kwargs):
            calls.append(self.identity)
            if len(calls) == 1:
                active.set()
                assert release.wait(3)
            return response([row("2330")])

        def close(self):
            closed.append(self.identity)

    monkeypatch.setattr(quotes.requests, "Session", Session)
    monkeypatch.setattr(quotes, "_TW_MIS_BOOTSTRAP_SESSION", None)
    with ThreadPoolExecutor(max_workers=1) as pool:
        monkeypatch.setattr(quotes, "_TW_MIS_HTTP_POOL", pool)
        worker = threading.Thread(target=lambda: output.append(quotes.fetch_tw_mis_last_prices(
            ["2330"], np.ones(1), parquet_root=tmp_path, empty_chunk_retry_attempts=0,
            on_progress=lambda *_: None)))
        worker.start()
        try:
            assert active.wait(1)
            assert quotes.warm_tw_mis_quote_client(force=True)["connection_retained"]
            assert not closed, "prewarm must never close an in-flight worker connection"
        finally:
            release.set()
            worker.join(3)
        assert not worker.is_alive()
        second = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
            empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert calls == [0, 1, 1], "an existing idle worker must claim the freshly validated connection"
    assert closed == [0]
    assert second.transport_timing["mis_requests"][0]["http_session_origin"] == "validated_prewarm_exclusive_handoff"


def test_shared_failure_metadata_dedupes_source_jobs_without_hiding_partial_success():
    first = quotes.PriceSnapshot(prices=np.array([100.]), source="fixture", transport_timing={
        "mis_source_call_id": "job-a", "mis_request_count": 1, "mis_failed_request_count": 0,
        "mis_http_error_statuses": [], "mis_requests": [{"http_status": 200}]})
    second = quotes.PriceSnapshot(prices=np.array([99.]), source="fixture", transport_timing={
        "mis_source_call_id": "job-b", "mis_request_count": 1, "mis_failed_request_count": 1,
        "mis_http_error_statuses": [504], "mis_http_retry_after_seconds": 90.,
        "mis_dispatch_stopped": True, "mis_unsubmitted_symbols": ["A", "B"],
        "mis_requests": [{"http_status": 504}]})
    timing = quotes._tw_mis_shared_transport([first, first, second], ["B"])
    assert timing["mis_source_call_ids"] == ["job-a", "job-b"]
    assert timing["mis_request_count"] == 2 and timing["mis_failed_request_count"] == 1
    assert [row["source_call_id"] for row in timing["mis_requests"]] == ["job-a", "job-b"]
    assert timing["mis_unsubmitted_symbols"] == ["B"]
    assert timing["mis_http_retry_after_seconds"] == 90.


def test_cached_refusal_skips_queued_http_and_retains_unsubmitted_scope(monkeypatch, tmp_path):
    admitted, release = threading.Event(), threading.Event()
    calls, output = [], []

    class Queue(ThreadPoolExecutor):
        count = 0

        def submit(self, *args, **kwargs):
            result = super().submit(*args, **kwargs)
            self.count += 1
            if self.count == 4:
                admitted.set()
            return result

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        assert release.wait(3)
        raise requests.HTTPError("fixture Retry-After", response=SimpleNamespace(
            status_code=504, headers={"Retry-After": "120"}))

    install_session(monkeypatch, get)
    with Queue(max_workers=1) as pool:
        monkeypatch.setattr(quotes, "_TW_MIS_HTTP_POOL", pool)
        worker = threading.Thread(target=lambda: output.append(quotes.fetch_tw_mis_last_prices(
            ["1000", "1001", "1002", "1003"], np.ones(4), parquet_root=tmp_path, chunk_size=1,
            max_parallel_requests=4, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)))
        worker.start()
        try:
            assert admitted.wait(1)
        finally:
            release.set()
            worker.join(3)
    assert not worker.is_alive() and calls == ["tse_1000.tw"]
    timing = output[0].transport_timing
    assert timing["mis_request_count"] == timing["mis_failed_request_count"] == 1
    assert timing["mis_cached_failure_count"] == 3
    assert timing["mis_unsubmitted_symbols"] == ["1001", "1002", "1003"]
    assert timing["mis_deferred_channel_count"] == 3


@pytest.fixture
def loopback_mis(monkeypatch):
    calls = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            import json
            channels = parse_qs(urlparse(self.path).query)["ex_ch"][0]
            calls.append(channels)
            status = self.server.fixture_status
            names = [channel.split("_", 1)[1].removesuffix(".tw") for channel in channels.split("|")]
            body = json.dumps({"rtcode": "0000", "msgArray": [row(name) for name in names]}).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if status >= 400:
                self.send_header("Retry-After", "120")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.fixture_status = 504
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=.01), daemon=True)
    thread.start()
    original = requests.sessions.Session.request

    def request(session, method, url, **kwargs):
        assert url == "https://mis.twse.com.tw/stock/api/getStockInfo.jsp", "no external network in this test"
        session.trust_env = False
        return original(session, method, f"http://127.0.0.1:{server.server_port}/stock/api/getStockInfo.jsp", **kwargs)

    monkeypatch.setattr(requests.sessions.Session, "request", request)
    try:
        yield server, calls
    finally:
        server.shutdown()
        server.server_close()
        thread.join(1)


@pytest.mark.parametrize("status", [500, 504])
def test_real_http_error_pause_and_expiry_recovery(monkeypatch, tmp_path, loopback_mis, status):
    server, calls = loopback_mis
    server.fixture_status = status
    symbols = [str(1000 + index) for index in range(160)]
    first = quotes.fetch_tw_mis_last_prices(symbols, np.ones(160), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0)
    assert calls == ["tse_2330.tw"]
    assert first.available_count == 0 and first.transport_timing["mis_http_error_statuses"] == [status]
    cached = quotes.fetch_tw_mis_last_prices(symbols, np.ones(160), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert len(calls) == 1 and cached.transport_timing["mis_request_count"] == 0
    key, _deadline, failure = quotes._TW_MIS_SERVER_RETRY_PROOF
    monkeypatch.setattr(quotes, "_TW_MIS_SERVER_RETRY_PROOF", (key, time.monotonic() - 1, failure))
    server.fixture_status = 200
    recovered = quotes.fetch_tw_mis_last_prices(symbols, np.ones(160), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert recovered.available_count == 160 and len(calls) == 3
    np.testing.assert_array_equal(recovered.open_prices, np.full(160, 100.))
    assert not recovered.transport_timing["mis_dispatch_stopped"]


def test_local_worker_queue_handoff_sends_one_full_query_not_speculative_duplicates(monkeypatch, tmp_path):
    release, occupied = threading.Event(), threading.Event()
    seen, output = [], []

    def block():
        occupied.set()
        assert release.wait(3)

    def get(params, _timeout):
        seen.append(params["ex_ch"])
        return response([row("2330"), row("2317")])

    install_session(monkeypatch, get)
    with ThreadPoolExecutor(max_workers=1) as pool:
        monkeypatch.setattr(quotes, "_TW_MIS_HTTP_POOL", pool)
        pool.submit(block)
        assert occupied.wait(1)
        worker = threading.Thread(target=lambda: output.append(quotes.fetch_tw_mis_last_prices(
            ["2330", "2317"], np.ones(2), parquet_root=tmp_path, chunk_size=2,
            max_parallel_requests=1, soft_retry_seconds=.03, empty_chunk_retry_attempts=0,
            on_progress=lambda *_: None)))
        worker.start()
        try:
            worker.join(.5)
            assert not worker.is_alive(), "queued work must use spare capacity without waiting for the busy pool"
            assert seen == ["tse_2330.tw|tse_2317.tw"]
        finally:
            release.set()
            worker.join(3)
    assert not worker.is_alive() and output[0].available_count == 2
    timing = output[0].transport_timing
    assert timing["mis_soft_retry_requests"] == 0
    assert timing["mis_queued_request_handoffs"] == 1
    assert timing["mis_soft_retry_clock"] == "http_start_excludes_worker_queue_v2"
    assert timing["mis_requests"][0]["worker_queue_ms"] >= 25
    assert timing["mis_requests"][0]["http_started_offset_ms"] >= 25


def test_unproven_source_gets_one_split_family_not_a_retry_burst(monkeypatch, tmp_path):
    release_original, release_retry = threading.Event(), threading.Event()
    first_retry, all_progress = threading.Event(), threading.Event()
    guard = threading.Lock()
    calls, observed, output = [], set(), []
    symbols = [str(1000 + index) for index in range(16)]

    def get(params, _timeout):
        names = [channel.split("_")[1].split(".")[0] for channel in params["ex_ch"].split("|")]
        with guard:
            calls.append(names)
        if len(names) == 4:
            assert release_original.wait(3)
        else:
            first_retry.set()
            assert release_retry.wait(3)
        return response([row(name) for name in names])

    def progress(names, _snapshot):
        observed.update(names)
        if set(symbols) <= observed:
            all_progress.set()

    install_session(monkeypatch, get)
    worker = threading.Thread(target=lambda: output.append(quotes.fetch_tw_mis_last_prices(
        symbols, np.ones(16), parquet_root=tmp_path, chunk_size=4, max_parallel_requests=4,
        soft_retry_seconds=.03, empty_chunk_retry_attempts=0, on_progress=progress)))
    worker.start()
    try:
        assert first_retry.wait(1)
        time.sleep(.1)
        with guard:
            assert len([names for names in calls if len(names) == 2]) == 2
            assert len([names for names in calls if len(names) == 4]) == 4
        release_retry.set()
        assert all_progress.wait(1), "healthy split responses must restore parallel progress"
        assert worker.is_alive(), "the original responses must remain receivable"
    finally:
        release_retry.set()
        release_original.set()
        worker.join(3)
    assert not worker.is_alive() and output[0].available_count == 16
    assert output[0].transport_timing["mis_unproven_hedge_peak"] == 2
    np.testing.assert_array_equal(output[0].open_prices, np.full(16, 100.))


@pytest.mark.parametrize("status", [500, 504])
def test_http_failure_keeps_status_and_bounded_response_layer_evidence(monkeypatch, tmp_path, status):
    denied = SimpleNamespace(status_code=status,
        headers={"Server": "nginx/private-secret", "Content-Type": "text/html; token=private-secret",
                 "Set-Cookie": "private-secret", "Via": "private-proxy"},
        raw=SimpleNamespace(version=11), request=SimpleNamespace(path_url="/private-secret"))

    def get(*_args):
        raise requests.HTTPError("private-secret", response=denied)

    install_session(monkeypatch, get)
    result = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
        max_parallel_requests=1, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    timing = result.transport_timing
    assert result.available_count == 0 and np.isnan(result.open_prices).all()
    assert timing["mis_http_error_statuses"] == [status]
    entry = timing["mis_requests"][0]
    assert entry["http_server_family"] == "nginx" and entry["http_content_type"] == "text/html"
    assert entry["http_protocol"] == 11 and entry["http_via_present"] is True
    assert "private" not in str(timing) and "secret" not in str(timing)


def test_http_200_body_timeout_is_not_misreported_as_http_server_error(monkeypatch, tmp_path):
    class SlowBody:
        status_code = 200
        headers = {"Server": "nginx", "Content-Type": "application/json"}

        def raise_for_status(self):
            pass

        @property
        def content(self):
            raise requests.ReadTimeout("private body content")

        def close(self):
            pass

    install_session(monkeypatch, lambda *_: SlowBody())
    result = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert result.available_count == 0
    timing = result.transport_timing
    assert timing["mis_http_error_statuses"] == []
    assert timing["mis_response_statuses_on_failure"] == [200]
    assert timing["mis_requests"][0]["failure_phase"] == "body_read"


@pytest.mark.parametrize("symbol", ["2330|otc_2317.tw", "../2330", "2330\n2317", "2330&delay=1", ""])
def test_invalid_symbol_cannot_inject_an_extra_mis_channel(symbol):
    assert _canonical_candidates(symbol, None) == []


@pytest.mark.parametrize("symbol", ["0050", "2330", "00637L", "2330A", "A", "B"])
def test_channel_validation_keeps_identifiers_as_text(symbol):
    assert _canonical_candidates(symbol, symbol + ".TW") == [f"tse_{symbol}.tw"]


def test_prewarm_source_error_is_not_a_healthy_transport_receipt(monkeypatch):
    install_session(monkeypatch, lambda *_: response([row("2330")], rtcode="9999"))
    with pytest.raises(RuntimeError, match="source error") as caught:
        quotes.warm_tw_mis_quote_client(force=True)
    assert quotes._TW_MIS_BOOTSTRAP_AT == 0
    assert caught.value.opening_transport_timing["mis_prewarm_http_status"] == 200
