from __future__ import annotations

from datetime import timedelta
from http.client import RemoteDisconnected
import threading
import time

import numpy as np
import pytest
import requests

from stockagent.live import quote_provider as quotes


@pytest.fixture(autouse=True)
def isolated_transport(monkeypatch):
    monkeypatch.setattr(quotes, "_TW_MIS_HTTP_LOCAL", threading.local())
    monkeypatch.setattr(quotes, "_TW_MIS_BATCH_LIMITS", {})
    monkeypatch.setattr(quotes, "_TW_MIS_BOOTSTRAP_COOKIES", {})
    monkeypatch.setattr(quotes, "_TW_MIS_BOOTSTRAP_AT", 0.)
    monkeypatch.setattr(quotes, "_TW_MIS_SERVER_RETRY_PROOF", None)
    monkeypatch.setattr(quotes, "load_symbol_yahoo_map", lambda _: {})
    monkeypatch.setattr(quotes, "_tw_mis_candidates", lambda symbol, _: [f"tse_{symbol}.tw"])


def response(rows, *, rtcode="0000"):
    return type("Response", (), {
        "status_code": 200,
        "elapsed": timedelta(milliseconds=15),
        "raise_for_status": lambda self: None,
        "json": lambda self: {"msgArray": rows, "rtcode": rtcode},
    })()


def row(symbol):
    return {"c": symbol, "z": "101", "o": "100", "v": "123",
            "tlong": "1791853200000"}


def install_session(monkeypatch, get):
    class Session:
        def __init__(self):
            self.headers = {}
            self.cookies = requests.cookies.RequestsCookieJar()

        def get(self, url, **kwargs):
            return get(kwargs["params"], kwargs["timeout"])

        def close(self):
            pass

    monkeypatch.setattr(quotes.requests, "Session", Session)


@pytest.mark.parametrize("timeout,batch_limit", [(.25, 3), (1.5, 20), (2., 20), (4., 80), (8., 80)])
def test_batch_size_matches_deadline_without_reducing_scope(monkeypatch, tmp_path, timeout, batch_limit):
    calls, progress = [], []

    def get(params, actual_timeout):
        assert actual_timeout == timeout
        names = [channel.split("_")[1].split(".")[0] for channel in params["ex_ch"].split("|")]
        calls.append(names)
        return response([row(name) for name in names])

    install_session(monkeypatch, get)
    symbols = [str(1000 + i) for i in range(85)]
    snapshot = quotes.fetch_tw_mis_last_prices(symbols, np.ones(len(symbols)),
        parquet_root=tmp_path, chunk_size=80, request_timeout_seconds=timeout,
        max_parallel_requests=4, empty_chunk_retry_attempts=0,
        on_progress=lambda names, values: progress.append((names, values)))
    assert max(map(len, calls)) == batch_limit
    assert sorted(name for batch in calls for name in batch) == symbols
    assert snapshot.available_count == len(symbols)
    np.testing.assert_array_equal(snapshot.open_prices, np.full(len(symbols), 100.))
    assert sum(len(names) for names, _ in progress) == len(symbols)
    timing = snapshot.transport_timing
    assert timing["mis_effective_chunk_size"] == batch_limit
    assert timing["mis_requested_chunk_size"] == 80
    assert timing["mis_request_count"] == len(calls)
    assert all(request["headers_ms"] == 15. for request in timing["mis_requests"])


def test_partial_batch_retry_only_queries_missing_names_and_preserves_original_clock(monkeypatch, tmp_path):
    calls, observed = [], []

    def get(params, _timeout):
        names = [channel.split("_")[1].split(".")[0] for channel in params["ex_ch"].split("|")]
        calls.append(names)
        return response([row(name) for name in (names[:1] if len(calls) == 1 else names)])

    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices(["2330", "2317", "2454"], np.ones(3),
        parquet_root=tmp_path, max_parallel_requests=1, empty_chunk_retry_attempts=1,
        empty_chunk_retry_delay_seconds=0,
        on_progress=lambda names, values: observed.append((names, values)))
    assert calls == [["2330", "2317", "2454"], ["2317", "2454"]]
    assert snapshot.available_count == 3
    assert snapshot.timestamps_ms[0] == observed[0][1].timestamps_ms[0]
    assert observed[0][0] == ["2330"]
    assert observed[1][0] == ["2317", "2454"]
    assert snapshot.transport_timing["mis_retry_rounds"] == 1
    np.testing.assert_array_equal(snapshot.open_prices, [100., 100., 100.])


def test_reported_source_error_never_becomes_a_price_or_no_first_trade(monkeypatch, tmp_path):
    install_session(monkeypatch, lambda *_: response([row("2330")], rtcode="9999"))
    snapshot = quotes.fetch_tw_mis_last_prices(["2330"], np.array([99.]),
        parquet_root=tmp_path, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert snapshot.available_count == 0
    assert np.isnan(snapshot.open_prices).all()
    assert not quotes.tw_session_no_open_print_mask(snapshot).any()
    assert snapshot.transport_timing["mis_failure_types"] == ["ValueError"]


def test_timeout_shape_is_reduced_after_probe_without_losing_scope(monkeypatch, tmp_path):
    calls = []

    def get(params, _timeout):
        names = [channel.split("_")[1].split(".")[0] for channel in params["ex_ch"].split("|")]
        calls.append(names)
        if len(names) > 40:
            raise requests.ReadTimeout("sensitive URL must not persist")
        return response([row(name) for name in names])

    install_session(monkeypatch, get)
    symbols = [str(1000 + i) for i in range(400)]

    def fetch(names):
        return quotes.fetch_tw_mis_last_prices(names, np.ones(len(names)),
            parquet_root=tmp_path, max_parallel_requests=4, request_timeout_seconds=4,
            empty_chunk_retry_attempts=0, on_progress=lambda *_: None)

    failed = fetch(symbols)
    assert failed.available_count == 0
    assert failed.transport_timing["mis_request_count"] == 4
    assert failed.transport_timing["mis_next_transport_chunk_size"] == 40
    assert failed.transport_timing["mis_deferred_channel_count"] == 80
    assert "sensitive" not in str(failed.transport_timing)
    assert fetch([symbols[0]]).available_count == 1
    calls.clear()
    recovered = fetch(symbols)
    assert recovered.available_count == len(symbols)
    assert recovered.requested_count == len(symbols)
    assert recovered.transport_timing["mis_effective_chunk_size"] == 40
    assert sorted(name for batch in calls for name in batch) == symbols
    np.testing.assert_array_equal(recovered.open_prices, np.full(len(symbols), 100.))


@pytest.mark.parametrize("kind", ["permission", "quota", "schema", "isolated", "small_tail"])
def test_batch_geometry_does_not_learn_from_unrelated_failures(kind):
    key, used = quotes._tw_mis_batch_geometry(80, 4.)
    sample = {"channel_count": 80, "failure_phase": "connect_tls_or_response_headers",
              "error_chain_types": ["ReadTimeout", "TimeoutError"]}
    samples = [dict(sample) for _ in range(4)]
    if kind in {"permission", "quota"}:
        for sample in samples:
            sample["http_status"] = 403 if kind == "permission" else 429
    elif kind == "schema":
        for sample in samples:
            sample["failure_phase"] = "schema_validation"
    elif kind == "isolated":
        samples = samples[:1]
    else:
        for sample in samples:
            sample["channel_count"] = 1
    assert quotes._tw_mis_learn_batch_geometry(key, used, samples, stopped=True) == 80


def test_geometry_old_jobs_cannot_over_reduce_or_restore_smaller_shape(monkeypatch):
    key, _ = quotes._tw_mis_batch_geometry(80, 4.)

    def learn(size):
        rows = [{"channel_count": size, "failure_phase": "connect_tls_or_response_headers",
                 "error_chain_types": ["ReadTimeout"]} for _ in range(4)]
        return quotes._tw_mis_learn_batch_geometry(key, size, rows, stopped=True)

    assert learn(80) == 40
    assert learn(80) == 40
    assert learn(40) == 20
    assert learn(80) == 20
    assert quotes._tw_mis_learn_batch_geometry(key, 1, [], stopped=False) == 20
    assert quotes._tw_mis_batch_geometry(8, 4.)[1] == 8
    assert quotes._tw_mis_batch_geometry(80, 8.)[1] == 80


def test_geometry_learns_from_four_late_timeouts_with_successful_split_retry():
    key, used = quotes._tw_mis_batch_geometry(80, 4.)
    failure = {"channel_count": 80, "failure_phase": "connect_tls_or_response_headers",
               "error_chain_types": ["ReadTimeout"]}
    split = {"channel_count": 40, "request_role": "soft_retry", "http_status": 200,
             "response_row_count": 40}
    assert quotes._tw_mis_learn_batch_geometry(key, used, [failure] * 4 + [split], stopped=False) == 40


def test_geometry_new_session_and_owner_do_not_inherit_failures(monkeypatch):
    key, _ = quotes._tw_mis_batch_geometry(80, 4.)
    quotes._TW_MIS_BATCH_LIMITS[key] = 10
    assert quotes._tw_mis_batch_geometry(80, 4.)[1] == 10
    monkeypatch.setattr(quotes.os, "getpid", lambda: key[0] + 1)
    assert quotes._tw_mis_batch_geometry(80, 4.)[1] == 80
    assert key not in quotes._TW_MIS_BATCH_LIMITS


def test_geometry_new_trading_day_does_not_inherit_failures(monkeypatch):
    from datetime import datetime, timedelta

    observed = datetime.now(quotes.ZoneInfo("Asia/Taipei"))

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed.astimezone(tz) if tz else observed.replace(tzinfo=None)

    monkeypatch.setattr(quotes, "datetime", Clock)
    key, _ = quotes._tw_mis_batch_geometry(80, 4.)
    quotes._TW_MIS_BATCH_LIMITS[key] = 10
    observed += timedelta(days=1)
    assert quotes._tw_mis_batch_geometry(80, 4.)[1] == 80
    assert key not in quotes._TW_MIS_BATCH_LIMITS


@pytest.mark.parametrize("failed", [False, True])
def test_request_timeline_uses_one_clock_and_keeps_failure_boundary(monkeypatch, tmp_path, failed):
    def get(params, _timeout):
        if failed:
            raise requests.ReadTimeout("private endpoint must not be recorded")
        return response([row(params["ex_ch"].split("_")[1].split(".")[0])])

    install_session(monkeypatch, get)
    result = quotes.fetch_tw_mis_last_prices(["2330", "2317"], np.ones(2),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    timeline = sorted(result.transport_timing["mis_requests"], key=lambda item: item["request_index"])
    assert [item["request_index"] for item in timeline] == [0, 1]
    for item in timeline:
        assert 0 <= item["enqueued_offset_ms"] <= item["request_started_offset_ms"]
        assert item["worker_queue_ms"] >= 0
        if failed:
            assert item["failed_offset_ms"] >= item["request_started_offset_ms"]
            assert "headers_received_offset_ms" not in item
            assert "body_received_offset_ms" not in item
            assert "decoded_rows_ready_offset_ms" not in item
        else:
            assert (item["request_started_offset_ms"] <= item["headers_received_offset_ms"]
                <= item["body_received_offset_ms"] <= item["decoded_rows_ready_offset_ms"])
            assert "failed_offset_ms" not in item
    assert "private endpoint" not in str(result.transport_timing)


def test_source_timing_includes_venue_preparation(monkeypatch, tmp_path):
    clock, offset = quotes.time.perf_counter, [0.]

    def prepare(_root):
        offset[0] += .2
        return {"2330": "2330.TW"}

    monkeypatch.setattr(quotes.time, "perf_counter", lambda: clock() + offset[0])
    monkeypatch.setattr(quotes, "load_symbol_yahoo_map", prepare)
    install_session(monkeypatch, lambda *_: response([row("2330")]))
    result = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1),
        parquet_root=tmp_path, empty_chunk_retry_attempts=0)
    timing = result.transport_timing
    assert timing["mis_timing_boundary"] == "source_entry_including_venue_map_and_arrays_v2"
    assert timing["mis_total_ms"] >= timing["mis_source_prepare_ms"] >= 200
    assert timing["mis_requests"][0]["enqueued_offset_ms"] >= timing["mis_source_prepare_ms"]


def test_transport_timeout_resets_only_broken_session_and_retains_other_rows(monkeypatch, tmp_path):
    calls = []
    sessions, closed = [], []

    class Session:
        def __init__(self):
            self.headers = {}
            self.cookies = requests.cookies.RequestsCookieJar()
            sessions.append(self)

        def get(self, _url, **kwargs):
            channel = kwargs["params"]["ex_ch"]
            calls.append(channel)
            if len(calls) == 1:
                raise requests.ReadTimeout("must not persist secret query or cookie")
            return response([row(channel.split("_")[1].split(".")[0])])

        def close(self):
            closed.append(self)

    monkeypatch.setattr(quotes.requests, "Session", Session)
    progress = []
    snapshot = quotes.fetch_tw_mis_last_prices(["2330", "2317"], np.array([99., 99.]),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1,
        empty_chunk_retry_attempts=1, empty_chunk_retry_delay_seconds=0,
        on_progress=lambda names, values: progress.append((names, values)))
    assert calls == ["tse_2330.tw", "tse_2317.tw", "tse_2330.tw"]
    # The process-wide pool may dispatch successive jobs to different workers;
    # each owns a separate healthy keep-alive session.
    assert 2 <= len(sessions) <= len(calls)
    assert closed == [sessions[0]]
    assert snapshot.available_count == 2
    assert snapshot.timestamps_ms[1] == progress[0][1].timestamps_ms[0]
    assert snapshot.transport_timing["mis_failed_request_count"] == 1
    assert snapshot.transport_timing["mis_failure_types"] == ["ReadTimeout"]
    assert "must not persist" not in str(snapshot.transport_timing)


def test_malformed_response_rows_are_unknown_not_fabricated(monkeypatch, tmp_path):
    install_session(monkeypatch, lambda *_: response([None, "bad", row("2330")]))
    snapshot = quotes.fetch_tw_mis_last_prices(["2330", "2317"], np.array([99., 99.]),
        parquet_root=tmp_path, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert snapshot.available_mask.tolist() == [True, False]
    assert np.isnan(snapshot.open_prices[1])
    assert not quotes.tw_session_no_open_print_mask(snapshot).any()


def test_repeated_peer_close_stops_sweep_without_erasing_success(monkeypatch, tmp_path):
    calls = []

    def get(params, _timeout):
        name = params["ex_ch"].split("_")[1].split(".")[0]
        calls.append(name)
        if len(calls) > 1:
            raise requests.ConnectionError(RemoteDisconnected("private text must not persist"))
        return response([row(name)])

    install_session(monkeypatch, get)
    symbols = [str(1000 + i) for i in range(30)]
    snapshot = quotes.fetch_tw_mis_last_prices(symbols, np.full(30, 99.),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1,
        empty_chunk_retry_attempts=2, empty_chunk_retry_delay_seconds=0,
        on_progress=lambda *_: None)
    assert len(calls) == 5  # one success, then four consecutive peer closes
    assert snapshot.available_count == 1
    assert snapshot.open_prices[0] == 100.
    assert np.isnan(snapshot.open_prices[1:]).all()
    timing = snapshot.transport_timing
    assert timing["mis_dispatch_stopped"]
    assert timing["mis_deferred_channel_count"] == 25
    assert timing["mis_unsubmitted_symbols"] == symbols[5:]
    assert timing["mis_retry_rounds"] == 0
    assert timing["mis_error_chain_types"] == ["ConnectionError", "RemoteDisconnected"]
    assert "private text" not in str(timing)


def test_explicit_rate_limit_stops_new_dispatch_and_does_not_retry(monkeypatch, tmp_path):
    calls = []

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        denied = requests.Response()
        denied.status_code = 429
        raise requests.HTTPError(response=denied)

    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices(["2330", "2317", "2454"], np.full(3, 99.),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1,
        empty_chunk_retry_attempts=2, empty_chunk_retry_delay_seconds=0,
        on_progress=lambda *_: None)
    assert len(calls) == 1
    assert snapshot.available_count == 0
    assert snapshot.transport_timing["mis_dispatch_stopped"]
    assert snapshot.transport_timing["mis_http_error_statuses"] == [429]
    assert snapshot.transport_timing["mis_deferred_channel_count"] == 2


def test_opening_mis_budget_is_independent_of_the_model_quorum_wait(monkeypatch, tmp_path):
    from stockagent.live import opening_price_acquisition as acquisition
    monkeypatch.delenv("STOCKAGENT_TW_OPENING_REQUEST_TIMEOUT_SECONDS", raising=False)
    monkeypatch.setattr(acquisition, "optional_opening_providers", lambda: {})
    seen = []

    def fetch(names, values, **kwargs):
        seen.append(kwargs)
        return quotes.PriceSnapshot(prices=values.copy(), source="twse_tpex:mis", available_count=0)

    monkeypatch.setattr(quotes, "fetch_tw_mis_last_prices", fetch)
    provider = acquisition.configured_opening_providers(tmp_path)["official_mis"]
    provider(["2330"], np.array([99.]), lambda *_: None)
    assert seen[0]["request_timeout_seconds"] == 4.
    assert seen[0]["soft_retry_seconds"] == 1.
    assert seen[0]["empty_chunk_retry_attempts"] == 0


def test_soft_retry_splits_slow_batch_without_cancelling_original(monkeypatch, tmp_path):
    original_release = threading.Event()
    retry_received = threading.Event()
    observed, calls, result = [], [], []

    def get(params, timeout):
        names = [channel.split("_")[1].split(".")[0] for channel in params["ex_ch"].split("|")]
        calls.append(names)
        assert timeout == 4.
        if len(names) == 4:
            assert original_release.wait(3.)
        else:
            retry_received.set()
        return response([row(name) for name in names])

    install_session(monkeypatch, get)
    symbols = ["1000", "1001", "1002", "1003"]
    def run():
        result.append(quotes.fetch_tw_mis_last_prices(symbols, np.ones(4),
            parquet_root=tmp_path, chunk_size=4, max_parallel_requests=1,
            request_timeout_seconds=4., soft_retry_seconds=.05, empty_chunk_retry_attempts=0,
            on_progress=lambda names, snapshot: observed.append((names, snapshot))))
    worker = threading.Thread(target=run)
    worker.start()
    try:
        assert retry_received.wait(1.)
        deadline = time.monotonic() + 1.
        while not observed and time.monotonic() < deadline:
            time.sleep(.005)
        assert observed and worker.is_alive()  # hedge arrived while original still waits
    finally:
        original_release.set()
        worker.join(4.)
    assert not worker.is_alive()
    assert calls[0] == symbols
    assert sorted(len(names) for names in calls) == [2, 2, 4]
    assert any(names == symbols for names, _snapshot in observed)  # late original accepted
    assert result[0].available_count == 4
    assert result[0].transport_timing["mis_soft_retry_requests"] == 2
    assert result[0].transport_timing["mis_soft_retry_policy"] == "split_once_keep_original_running_v1"


def test_soft_retry_never_bypasses_explicit_source_rate_limit(monkeypatch, tmp_path):
    calls = []
    def get(params, _timeout):
        calls.append(params["ex_ch"])
        denied = requests.Response()
        denied.status_code = 429
        raise requests.HTTPError(response=denied)

    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices(["2330", "2317"], np.ones(2),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1,
        request_timeout_seconds=4., soft_retry_seconds=.05, empty_chunk_retry_attempts=0,
        on_progress=lambda *_: None)
    assert len(calls) == 1
    assert snapshot.transport_timing["mis_http_error_statuses"] == [429]
    assert snapshot.transport_timing["mis_soft_retry_requests"] == 0


def test_successful_soft_retries_free_next_priority_batch_without_closing_original(monkeypatch, tmp_path):
    release = threading.Event()
    next_batch = threading.Event()
    seen, result = [], []
    symbols = ["1000", "1001", "1002", "1003"]

    def get(params, _timeout):
        names = [channel.split("_")[1].split(".")[0] for channel in params["ex_ch"].split("|")]
        seen.append(names)
        if names == symbols[:2]:
            assert release.wait(3.)
        elif names == symbols[2:]:
            next_batch.set()
        return response([row(name) for name in names])

    install_session(monkeypatch, get)
    worker = threading.Thread(target=lambda: result.append(quotes.fetch_tw_mis_last_prices(
        symbols, np.ones(4), parquet_root=tmp_path, chunk_size=2, max_parallel_requests=1,
        request_timeout_seconds=4., soft_retry_seconds=.05, empty_chunk_retry_attempts=0,
        on_progress=lambda *_: None)))
    worker.start()
    try:
        assert next_batch.wait(1.), "slow original held the priority window after both retries returned"
        assert worker.is_alive(), "original must still be accepted, not cancelled"
    finally:
        release.set()
        worker.join(4.)
    assert not worker.is_alive() and result[0].available_count == 4
    assert seen[0] == symbols[:2] and symbols[2:] in seen


def test_fast_peer_close_uses_one_fresh_connection_while_other_originals_remain_receivable(monkeypatch, tmp_path):
    release, rescue_received = threading.Event(), threading.Event()
    started = threading.Barrier(4)
    guard = threading.Lock()
    calls, progress, output = [], [], []
    symbols = [str(1000 + index) for index in range(8)]

    class Session:
        def __init__(self):
            self.headers, self.cookies = {}, requests.cookies.RequestsCookieJar()

        def close(self):
            pass

        def get(self, _url, **kwargs):
            names = [channel.split("_")[1].split(".")[0]
                     for channel in kwargs["params"]["ex_ch"].split("|")]
            with guard:
                attempt = 1 + sum(previous == names for previous, _client in calls)
                calls.append((names, self))
            if attempt == 1:
                started.wait(2.)
            if names == symbols[:2]:
                if attempt == 1:
                    raise requests.ConnectionError(RemoteDisconnected("do not persist private text"))
                rescue_received.set()
            else:
                assert release.wait(3.)
            return response([row(name) for name in names])

    monkeypatch.setattr(quotes.requests, "Session", Session)
    worker = threading.Thread(target=lambda: output.append(quotes.fetch_tw_mis_last_prices(
        symbols, np.ones(8), parquet_root=tmp_path, chunk_size=2, max_parallel_requests=4,
        request_timeout_seconds=4., soft_retry_seconds=1., empty_chunk_retry_attempts=0,
        on_progress=lambda names, snapshot: progress.append((names, snapshot)))))
    worker.start()
    try:
        assert rescue_received.wait(2.), "fresh GET must not wait for unrelated hard timeouts"
        assert worker.is_alive(), "the other original responses must remain receivable"
    finally:
        release.set()
        worker.join(4.)
    assert not worker.is_alive() and output[0].available_count == 8
    retries = [client for names, client in calls if names == symbols[:2]]
    assert len(retries) == 2 and retries[0] is not retries[1]
    timing = output[0].transport_timing
    assert timing["mis_connection_retry_requests"] == 1
    assert timing["mis_failed_request_count"] == 1
    assert timing["mis_request_count"] == 5
    assert timing["mis_soft_retry_requests"] == 0
    rescued = [item for item in timing["mis_requests"] if item["request_role"] == "connection_retry"]
    assert len(rescued) == 1 and rescued[0]["http_session_origin"] == "fresh_connection_rescue"
    assert rescued[0]["request_family_index"] == 0 and rescued[0]["http_status"] == 200
    assert len({item["request_index"] for item in timing["mis_requests"]}) == 5
    assert "do not persist private text" not in str(timing)
    assert sorted(name for names, _snapshot in progress for name in names) == symbols
    np.testing.assert_array_equal(output[0].open_prices, np.full(8, 100.))


def test_fresh_connection_rescue_is_bounded_and_circuit_retains_all_failures(monkeypatch, tmp_path):
    calls = []

    def get(params, _timeout):
        calls.append(params["ex_ch"])
        raise requests.ConnectionError(RemoteDisconnected("not an HTTP status"))

    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices([str(1000 + index) for index in range(10)], np.ones(10),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1, soft_retry_seconds=.05,
        empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    timing = snapshot.transport_timing
    assert timing["mis_connection_retry_requests"] == 1
    assert timing["mis_failed_request_count"] == len(calls) == 4
    assert calls.count("tse_1000.tw") == 2
    assert timing["mis_dispatch_stopped"] and snapshot.available_count == 0
    assert not quotes.tw_session_no_open_print_mask(snapshot).any()


@pytest.mark.parametrize("failure", ["timeout", "schema", 403, 429, 500, 504])
def test_fresh_connection_rescue_does_not_bypass_other_failure_classes(monkeypatch, tmp_path, failure):
    def get(_params, _timeout):
        if failure == "timeout":
            raise requests.ReadTimeout("not a closed keep-alive connection")
        if failure == "schema":
            return response([], rtcode="9999")
        denied = requests.Response()
        denied.status_code = failure
        raise requests.HTTPError(response=denied)

    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
        soft_retry_seconds=.05, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    assert snapshot.transport_timing["mis_connection_retry_requests"] == 0
    assert snapshot.available_count == 0


@pytest.mark.parametrize("retry_after", [None, "60"])
def test_gateway_502_one_fresh_rescue_keeps_failure_and_respects_server_deadline(monkeypatch, tmp_path, retry_after):
    calls = []
    def get(params, _timeout):
        calls.append(params["ex_ch"])
        if len(calls) == 1:
            failed = requests.Response()
            failed.status_code = 502
            failed._content, failed._content_consumed = b"gateway fixture", True
            if retry_after is not None:
                failed.headers["Retry-After"] = retry_after
            return failed
        return response([row("2330")])
    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices(["2330"], np.ones(1), parquet_root=tmp_path,
        soft_retry_seconds=.05, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    timing = snapshot.transport_timing
    assert timing["mis_failed_request_count"] == 1
    assert timing["mis_http_error_statuses"] == [502]
    expected = 1 if retry_after is None else 0
    assert timing["mis_gateway_retry_requests"] == expected
    assert timing["mis_connection_retry_requests"] == expected
    assert snapshot.available_count == expected
    assert len(calls) == 1 + expected
    if expected:
        rescued = next(item for item in timing["mis_requests"] if item["request_role"] == "connection_retry")
        assert rescued["fast_retry_reason"] == "transient_gateway_502"
        assert rescued["http_session_origin"] == "fresh_connection_rescue"
    else:
        assert timing["mis_dispatch_stop_reason"] == "server_retry_after"
        assert not quotes.tw_session_no_open_print_mask(snapshot).any()


def test_repeated_502_cannot_create_unbounded_fast_retries(monkeypatch, tmp_path):
    calls = []
    def get(params, _timeout):
        calls.append(params["ex_ch"])
        failed = requests.Response()
        failed.status_code = 502
        failed._content, failed._content_consumed = b"gateway fixture", True
        return failed
    install_session(monkeypatch, get)
    snapshot = quotes.fetch_tw_mis_last_prices([str(1000 + i) for i in range(12)], np.ones(12),
        parquet_root=tmp_path, chunk_size=1, max_parallel_requests=1,
        soft_retry_seconds=.05, empty_chunk_retry_attempts=0, on_progress=lambda *_: None)
    timing = snapshot.transport_timing
    assert timing["mis_gateway_retry_requests"] == 1
    assert timing["mis_request_count"] == timing["mis_failed_request_count"] == len(calls) == 4
    assert calls.count("tse_1000.tw") == 2
    assert timing["mis_dispatch_stopped"] and snapshot.available_count == 0
