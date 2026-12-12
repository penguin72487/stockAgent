from __future__ import annotations

from collections import deque
from datetime import date
import sys
import threading
import time
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np
import pytest

from stockagent.live import quote_provider


@pytest.fixture(autouse=True)
def _isolate_query_window(monkeypatch):
    monkeypatch.setattr(quote_provider, "_SHIOAJI_HISTORY_REQUEST_TIMES", deque())


def test_fast_quote_scalar_parser_preserves_legacy_values():
    from decimal import Decimal
    from fractions import Fraction

    values = [None, True, False, 0, -1, 100, 2**53 + 1, 10**400, 0.0,
              -0.0, 0.1, 5e-324, float("nan"), float("inf"), -float("inf"),
              np.float32(0.1), np.float64(0.1), np.int64(100), Decimal("0.1"),
              Decimal("NaN"), Fraction(1, 3), " 1,234.50 ", "1e-8", "0", "-",
              "--", "null", "None", "bad", [100], complex(1, 0)]

    def legacy(value):
        try:
            text = str(value).strip()
            if not text or text in {"-", "--", "null", "None"}:
                return None
            parsed = float(text.replace(",", ""))
        except Exception:
            return None
        return parsed if np.isfinite(parsed) and parsed > 0.0 else None

    for value in values:
        expected = legacy(value)
        actual = quote_provider._float_or_none(value)
        assert actual == expected
        assert type(actual) is type(expected)


class _Contracts:
    def __init__(self, values):
        self.values = values

    def get(self, code):
        return self.values.get(str(code))


class _FakeApi:
    def __init__(self, contracts):
        self.contracts = _Contracts(contracts)
        self.batch_sizes: list[int] = []
        self.snapshot_timeouts: list[int] = []
        self.logged_out = False

    def _snapshot_rows(self, contracts):
        now_ns = int(
            np.datetime64(
                __import__("datetime").datetime.now(ZoneInfo("Asia/Taipei")).replace(tzinfo=None),
                "ns",
            ).astype(np.int64)
        )
        return [
            SimpleNamespace(
                ts=now_ns,
                code=contract.code,
                open=100.0,
                high=102.0,
                low=99.0,
                close=101.0,
                total_volume=500.0,
                buy_price=100.5,
                sell_price=101.0,
                buy_volume=8.0,
                sell_volume=7.0,
            )
            for contract in contracts
        ]

    def snapshots(self, contracts, timeout=30000, cb=None):
        self.batch_sizes.append(len(contracts))
        self.snapshot_timeouts.append(int(timeout))
        rows = self._snapshot_rows(contracts)
        if cb is not None:
            cb(rows)
            return []
        return rows

    def logout(self):
        self.logged_out = True


def _reset_shioaji_connection_state(monkeypatch):
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", None)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_LOGIN_RETRY_AFTER", 0.0)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_LOGIN_FAILURES", 0)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_LAST_LOGIN_ERROR", None)


@pytest.mark.parametrize("submission_fails", [False, True])
def test_avoided_accounting_is_outside_cache_lock_after_native_submission(monkeypatch, submission_fails):
    _reset_shioaji_connection_state(monkeypatch)
    symbols = [str(1000 + i) for i in range(600)]
    contracts = {code: SimpleNamespace(code=code, reference=100., limit_up=110., limit_down=90.)
                 for code in symbols}
    submitted, accounting = [], []

    class API(_FakeApi):
        def snapshots(self, contracts, timeout=30000, cb=None):
            submitted.append(len(contracts))
            if submission_fails:
                raise RuntimeError("controlled native submission failure")
            return super().snapshots(contracts, timeout=timeout, cb=cb)

    api = API(contracts)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", contracts)
    row = {"price": 100., "open": 100., "received_ms": int(time.time()*1000)}
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE",
        {code: (time.monotonic(), dict(row)) for code in symbols[:500]})
    monkeypatch.setattr(quote_provider, "_load_prepared_tw_price_limits", lambda *_: ({}, None))

    def record(**kwargs):
        assert submitted == [100], "cache accounting must not delay native request submission"
        # A different thread must acquire the lock: an RLock on this same
        # thread would not detect accidental I/O inside the cache critical section.
        acquired = threading.Event()
        def probe():
            with quote_provider._SHIOAJI_STOCK_LOCK:
                acquired.set()
        thread = threading.Thread(target=probe)
        thread.start()
        assert acquired.wait(1), "durable accounting still holds the stock cache lock"
        thread.join()
        accounting.append(kwargs)

    monkeypatch.setattr(quote_provider, "record_avoided_query", record)
    if submission_fails:
        with pytest.raises(RuntimeError, match="submission failure"):
            quote_provider._fetch_shioaji_stock_snapshots_once(symbols, np.full(600, 99.),
                api=api, cache_ttl_seconds=100.)
    else:
        result = quote_provider._fetch_shioaji_stock_snapshots_once(symbols, np.full(600, 99.),
            api=api, cache_ttl_seconds=100.)
        assert result.available_count == 600
        assert result.transport_timing["snapshot_avoided_query_record_ms"] >= 0
    assert len(accounting) == 1 and accounting[0]["count"] == 1 and accounting[0]["rows"] == 500


@pytest.mark.parametrize("used", [950, None])
def test_stock_snapshot_does_not_wait_for_quota_observations(monkeypatch, tmp_path, used):
    from stockagent.live import shioaji_traffic_ledger as traffic

    contract = SimpleNamespace(code="2330", reference=100.0, limit_up=110.0, limit_down=90.0)

    class MeterApi(_FakeApi):
        def __init__(self):
            super().__init__({"2330": contract})
            self.usage_calls = 0

        def usage(self):
            self.usage_calls += 1
            if used is None:
                raise TimeoutError("slow quota meter must not delay a valid quote")
            return SimpleNamespace(bytes=used, limit_bytes=1_000)

    api, events = MeterApi(), []
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(traffic, "record_traffic_event", events.append)
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})

    snapshot = quote_provider.fetch_shioaji_stock_snapshots(["2330"], np.array([99.0]))

    assert snapshot.available_count == 1
    np.testing.assert_allclose(snapshot.bid_prices, [100.5])
    assert api.usage_calls == 0
    assert events[0]["request_count"] == 1 and events[0]["rows"] == 1
    assert events[0]["usage_observation"] == "not_sampled_latency_critical"
    assert snapshot.transport_timing["snapshot_request_body_ms"] >= 0.0
    assert snapshot.transport_timing["snapshot_usage_before_ms"] == 0.0
    assert snapshot.transport_timing["snapshot_usage_after_ms"] == 0.0
    assert snapshot.transport_timing["snapshot_ledger_record_ms"] >= 0.0
    assert snapshot.transport_timing["snapshot_total_ms"] >= 0.0
    for phase in (
        "lock_queue", "contract_prepare", "submit", "callback_wait",
        "callback_parse", "output_assemble", "limit_resolve",
    ):
        assert 0.0 <= snapshot.transport_timing[f"snapshot_{phase}_ms"] <= snapshot.transport_timing["snapshot_total_ms"]
    assert 0.0 <= snapshot.transport_timing["snapshot_first_callback_ms"] <= snapshot.transport_timing["snapshot_last_callback_ms"]


def test_shioaji_login_failure_uses_fast_bounded_adaptive_retry(monkeypatch):
    class BrokenApi:
        def __init__(self, *, simulation):
            assert simulation is True

        def set_event_callback(self, _callback):
            return None

        def login(self, **_kwargs):
            raise RuntimeError("temporary login failure")

        def logout(self):
            return None

    clock = [100.0]
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider.time, "monotonic", lambda: clock[0])
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=BrokenApi))
    monkeypatch.setenv("SHIOAJI_API_KEY", "test-key")
    monkeypatch.setenv("SHIOAJI_SECRET_KEY", "test-secret")

    for expected_delay in (2.0, 4.0, 8.0, 16.0, 30.0, 30.0):
        try:
            quote_provider._shioaji_stock_api()
        except RuntimeError as exc:
            assert "temporary login failure" in str(exc)
        else:
            raise AssertionError("broken login must fail")
        assert quote_provider._SHIOAJI_STOCK_LOGIN_RETRY_AFTER == (
            clock[0] + expected_delay
        )
        clock[0] = quote_provider._SHIOAJI_STOCK_LOGIN_RETRY_AFTER


def test_historical_stock_entry_books_preserve_taipei_wall_clock_and_each_side(
    monkeypatch,
) -> None:
    from stockagent.live import shioaji_traffic_ledger as traffic

    contract = SimpleNamespace(code="2330")
    bid_ts = int(np.datetime64("2026-08-13T09:00:07", "ns").astype(np.int64))
    ask_ts = int(np.datetime64("2026-08-13T09:00:09", "ns").astype(np.int64))

    class HistoricalApi:
        contracts = _Contracts({"2330": contract})
        usage_calls = 0

        def usage(self):
            self.usage_calls += 1
            return SimpleNamespace(bytes=100, limit_bytes=1_000)

        def ticks(self, **kwargs):
            assert kwargs["contract"] is contract
            assert kwargs["date"] == "2026-08-13"
            assert kwargs["time_start"] == "09:00:00"
            assert kwargs["time_end"] == "09:00:59"
            return SimpleNamespace(
                ts=np.asarray([bid_ts, ask_ts], dtype=np.int64),
                close=np.asarray([1_000.0, 1_005.0]),
                bid_price=np.asarray([999.0, 1_000.0]),
                bid_volume=np.asarray([3.0, 4.0]),
                ask_price=np.asarray([0.0, 1_005.0]),
                ask_volume=np.asarray([0.0, 7.0]),
            )

    api, events = HistoricalApi(), []
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_defer_live_0901_history", lambda *_a, **_kwargs: False)
    monkeypatch.setattr(quote_provider, "_shioaji_stock_api", lambda: api)
    monkeypatch.setattr(traffic, "record_traffic_event", events.append)
    monkeypatch.setitem(
        sys.modules,
        "shioaji",
        SimpleNamespace(TicksQueryType=SimpleNamespace(RangeTime="range")),
    )

    books, receipt = quote_provider.fetch_shioaji_historical_stock_entry_books(
        ["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert books["2330"]["bid"] == 999.0
    assert books["2330"]["ask"] == 1_005.0
    assert books["2330"]["bid_quote_at"].startswith("2026-08-13T09:00:07")
    assert books["2330"]["ask_quote_at"].startswith("2026-08-13T09:00:09")
    assert "+08:00" in str(books["2330"]["ask_quote_at"])
    assert receipt["resolved_book_symbols"] == 1
    assert receipt["stopped_for_traffic"] is False
    assert receipt["traffic_budget_state"] == "admitted"
    assert api.usage_calls == 2 and events[0]["request_count"] == 1


@pytest.mark.parametrize(
    ("used", "protected", "state"),
    [(899, True, "not_queried"), (900, False, "live_reserve"),
     (None, False, "usage_unverified")],
)
def test_historical_entry_book_preserves_unqueried_symbols_at_live_reserve(
    monkeypatch, used, protected, state,
):
    def usage():
        if used is None:
            raise TimeoutError("quota meter unavailable")
        return SimpleNamespace(bytes=used, limit_bytes=1_000)

    def no_ticks(**_kwargs):
        pytest.fail("historical tick requests cannot enter the live reserve")

    api = SimpleNamespace(usage=usage, ticks=no_ticks,
                          contracts=_Contracts({"2330": SimpleNamespace(code="2330")}))
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_defer_live_0901_history", lambda *_a, **_k: protected)
    monkeypatch.setattr(quote_provider, "_shioaji_stock_api",
                        lambda: pytest.fail("do not log in during live") if protected else api)
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace())
    books, receipt = quote_provider.fetch_shioaji_historical_stock_entry_books(
        ["2330"], trading_date=date(2026, 8, 13))

    assert books == {}
    assert receipt["traffic_budget_state"] == state
    assert receipt["deferred_for_live_session"] is protected
    assert receipt["unqueried_symbols"] == 1 and receipt["source_empty_symbols"] == 0


def test_shioaji_warm_client_validates_and_replaces_expired_session(monkeypatch):
    class ExpiredApi:
        def __init__(self):
            self.logged_out = False

        def usage(self):
            raise RuntimeError("401 Token is expired")

        def logout(self):
            self.logged_out = True

    class FreshApi:
        def __init__(self, *, simulation):
            assert simulation is True
            self.login_kwargs = None
            self.usage_calls = 0

        def set_event_callback(self, _callback):
            return None

        def login(self, **kwargs):
            self.login_kwargs = kwargs

        def usage(self):
            self.usage_calls += 1
            return 0

        def logout(self):
            return None

    expired = ExpiredApi()
    fresh_instances: list[FreshApi] = []

    def create_fresh(*, simulation):
        api = FreshApi(simulation=simulation)
        fresh_instances.append(api)
        return api

    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", expired)
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=create_fresh))
    monkeypatch.setenv("SHIOAJI_API_KEY", "test-key")
    monkeypatch.setenv("SHIOAJI_SECRET_KEY", "test-secret")

    quote_provider.warm_shioaji_stock_quote_client()

    assert expired.logged_out is True
    assert len(fresh_instances) == 1
    assert fresh_instances[0].login_kwargs == {
        "api_key": "test-key",
        "secret_key": "test-secret",
        "subscribe_trade": False,
        "force_refresh": True,
    }
    assert fresh_instances[0].usage_calls == 1
    assert quote_provider._SHIOAJI_STOCK_API is fresh_instances[0]


def test_shioaji_warm_client_primes_contracts_without_prefetching_snapshots(
    monkeypatch,
):
    contracts = {
        "2330": SimpleNamespace(code="2330"),
        "2317": SimpleNamespace(code="2317"),
    }

    class WarmApi:
        def __init__(self):
            self.contracts = _Contracts(contracts)
            self.usage_calls = 0
            self.snapshot_calls = 0

        def usage(self):
            self.usage_calls += 1
            return 0

        def snapshots(self, _contracts):
            self.snapshot_calls += 1
            raise AssertionError("preopen contract priming must not fetch quotes")

    api = WarmApi()
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)

    receipt = quote_provider.warm_shioaji_stock_quote_client(
        ["2330", "2317", "2330", "missing"]
    )

    assert receipt == {
        "ready": False,
        "connection_scope": "process",
        "requested_count": 3,
        "primed_count": 2,
        "resolved_count": 2,
        "missing_count": 1,
        "snapshot_prefetched": False,
    }
    assert api.usage_calls == 1
    assert api.snapshot_calls == 0
    assert set(quote_provider._SHIOAJI_STOCK_CONTRACTS) == {
        "2330",
        "2317",
        "missing",
    }

    contracts["missing"] = SimpleNamespace(code="missing")
    healed = quote_provider.warm_shioaji_stock_quote_client(
        ["2330", "2317", "missing"]
    )
    assert healed["ready"] is True
    assert healed["primed_count"] == 3
    assert healed["resolved_count"] == 3
    assert healed["missing_count"] == 0


def test_shioaji_stock_snapshot_reconnects_once_after_session_failure(
    monkeypatch, tmp_path
):
    contract = SimpleNamespace(
        code="2330",
        reference=100.0,
        limit_up=110.0,
        limit_down=90.0,
    )

    class ExpiredApi(_FakeApi):
        def snapshots(self, contracts, timeout=30000, cb=None):
            del contracts, timeout, cb
            raise RuntimeError("SessionNotEstablished")

    class FreshApi(_FakeApi):
        def __init__(self, *, simulation):
            assert simulation is True
            super().__init__({"2330": contract})
            self.login_kwargs = None

        def set_event_callback(self, _callback):
            return None

        def login(self, **kwargs):
            self.login_kwargs = kwargs

    expired = ExpiredApi({"2330": contract})
    fresh_instances: list[FreshApi] = []

    def create_fresh(*, simulation):
        api = FreshApi(simulation=simulation)
        fresh_instances.append(api)
        return api

    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", expired)
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=create_fresh))
    monkeypatch.setenv("SHIOAJI_API_KEY", "test-key")
    monkeypatch.setenv("SHIOAJI_SECRET_KEY", "test-secret")

    snapshot = quote_provider.fetch_shioaji_stock_snapshots(
        ["2330"],
        np.asarray([99.0], dtype=np.float64),
    )

    assert expired.logged_out is True
    assert len(fresh_instances) == 1
    assert fresh_instances[0].login_kwargs["force_refresh"] is True
    assert snapshot.available_count == 1
    np.testing.assert_allclose(snapshot.bid_prices, [100.5])


def test_silent_snapshot_timeout_probes_lost_session_before_reconnect(
    monkeypatch, tmp_path
):
    contract = SimpleNamespace(code="2330", reference=100.0, limit_up=110.0, limit_down=90.0)

    class DisconnectedApi(_FakeApi):
        def snapshots(self, contracts, timeout=30000, cb=None):
            assert timeout == 0 and cb is not None
            return []  # Native API never invokes the callback after disconnect.

        def usage(self):
            raise RuntimeError("SessionNotEstablished")

    class FreshApi(_FakeApi):
        def __init__(self, *, simulation):
            assert simulation is True
            super().__init__({"2330": contract})

        def login(self, **_kwargs):
            return None

    stale = DisconnectedApi({"2330": contract})
    fresh: list[FreshApi] = []

    def new_api(*, simulation):
        api = FreshApi(simulation=simulation)
        fresh.append(api)
        return api

    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_SNAPSHOT_TIMEOUT_MS", "250")
    monkeypatch.setenv("SHIOAJI_API_KEY", "test-key")
    monkeypatch.setenv("SHIOAJI_SECRET_KEY", "test-secret")
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", stale)
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=new_api))

    result = quote_provider.fetch_shioaji_stock_snapshots(
        ["2330"], np.asarray([99.0], dtype=np.float64)
    )
    assert stale.logged_out is True
    assert len(fresh) == 1
    assert result.available_count == 1


def test_empty_snapshot_with_healthy_session_does_not_relogin(monkeypatch, tmp_path):
    contract = SimpleNamespace(code="2330", reference=100.0, limit_up=110.0, limit_down=90.0)

    class EmptyApi(_FakeApi):
        def snapshots(self, contracts, timeout=30000, cb=None):
            assert timeout == 0 and cb is not None
            cb([])
            return []

        def usage(self):
            return SimpleNamespace(bytes=100, limit_bytes=1000)

    api = EmptyApi({"2330": contract})
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)

    try:
        quote_provider.fetch_shioaji_stock_snapshots(
            ["2330"], np.asarray([99.0], dtype=np.float64)
        )
    except RuntimeError as exc:
        assert "no usable stock snapshots" in str(exc)
    else:
        raise AssertionError("empty snapshot must fail closed")
    assert api.logged_out is False
    assert quote_provider._SHIOAJI_STOCK_API is api


def test_shioaji_stock_snapshots_batch_and_reuse_cache(monkeypatch, tmp_path):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    symbols = [f"{idx:04d}" for idx in range(501)]
    contracts = {
        code: SimpleNamespace(
            code=code,
            reference=98.0,
            limit_up=107.5,
            limit_down=88.5,
        )
        for code in symbols
    }
    api = _FakeApi(contracts)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})

    first = quote_provider.fetch_shioaji_stock_snapshots(
        symbols,
        np.full((len(symbols),), 90.0, dtype=np.float64),
        cache_ttl_seconds=15.0,
    )
    second = quote_provider.fetch_shioaji_stock_snapshots(
        symbols,
        np.full((len(symbols),), 90.0, dtype=np.float64),
        cache_ttl_seconds=15.0,
    )

    assert api.batch_sizes == [500, 1]
    assert api.snapshot_timeouts == [0, 0]
    assert first.source.startswith("shioaji:stock_snapshot")
    assert first.available_count == 501
    assert np.all(first.open_prices == 100.0)
    assert np.all(first.bid_prices == 100.5)
    assert np.all(first.ask_prices == 101.0)
    assert np.all(first.upper_limit_prices == 107.5)
    assert np.all(first.lower_limit_prices == 88.5)
    assert np.all(first.timestamps_ms > 0)
    assert np.all(first.exchange_timestamps_ms > 0)
    assert np.array_equal(second.prices, first.prices)


def test_shioaji_stock_snapshot_batches_are_all_in_flight_before_waiting(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    symbols = [f"{idx:04d}" for idx in range(1001)]
    contracts = {
        code: SimpleNamespace(
            code=code,
            reference=100.0,
            limit_up=110.0,
            limit_down=90.0,
        )
        for code in symbols
    }

    class DeferredCallbackApi(_FakeApi):
        def __init__(self):
            super().__init__(contracts)
            self.pending = []

        def snapshots(self, requested, timeout=30000, cb=None):
            assert timeout == 0
            assert cb is not None
            self.batch_sizes.append(len(requested))
            self.snapshot_timeouts.append(int(timeout))
            self.pending.append((list(requested), cb))
            # No response is released until all three requests have been
            # submitted. A sequential implementation deadlocks this test.
            if len(self.pending) == 3:
                pending = list(self.pending)
                for batch, callback in pending:
                    callback(self._snapshot_rows(batch))
            return []

    api = DeferredCallbackApi()
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})

    snapshot = quote_provider.fetch_shioaji_stock_snapshots(
        symbols,
        np.full((len(symbols),), 90.0, dtype=np.float64),
    )

    assert api.batch_sizes == [500, 500, 1]
    assert api.snapshot_timeouts == [0, 0, 0]
    assert snapshot.available_count == len(symbols)
    assert snapshot.source.endswith("+nonblocking_batch_callbacks")


def test_shioaji_stock_snapshot_ignores_duplicate_late_batch_callback(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_SNAPSHOT_TIMEOUT_MS", "250")
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    contracts = {
        code: SimpleNamespace(
            code=code,
            reference=100.0,
            limit_up=110.0,
            limit_down=90.0,
        )
        for code in ("2330", "2317")
    }

    class OneLateBatchApi(_FakeApi):
        def __init__(self):
            super().__init__(contracts)
            self.late_callback = None

        def snapshots(self, requested, timeout=30000, cb=None):
            assert timeout == 0
            assert cb is not None
            self.batch_sizes.append(len(requested))
            self.snapshot_timeouts.append(int(timeout))
            rows = self._snapshot_rows(requested)
            cb(rows[:1])
            self.late_callback = lambda: cb(rows[1:])
            return []

    api = OneLateBatchApi()
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})

    snapshot = quote_provider.fetch_shioaji_stock_snapshots(
        ["2330", "2317"],
        np.asarray([90.0, 80.0], dtype=np.float64),
    )
    assert snapshot.available_mask.tolist() == [True, False]
    assert api.late_callback is not None
    api.late_callback()
    assert "2317" not in quote_provider._SHIOAJI_STOCK_CACHE


def test_shioaji_stock_snapshots_fail_closed_without_usable_rows(monkeypatch):
    api = _FakeApi({})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})

    try:
        quote_provider.fetch_shioaji_stock_snapshots(
            ["missing"],
            np.asarray([1.0], dtype=np.float64),
        )
    except RuntimeError as exc:
        assert "no usable stock snapshots" in str(exc)
    else:
        raise AssertionError("missing Shioaji quotes must fail closed")


def test_shioaji_stock_snapshots_never_revive_expired_rows_after_partial_reply(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    contracts = {
        code: SimpleNamespace(
            code=code,
            reference=100.0,
            limit_up=110.0,
            limit_down=90.0,
        )
        for code in ("2330", "2317")
    }

    class PartialReplyApi(_FakeApi):
        def __init__(self):
            super().__init__(contracts)
            self.calls = 0

        def snapshots(self, requested, timeout=30000, cb=None):
            self.calls += 1
            rows = self._snapshot_rows(requested)
            self.batch_sizes.append(len(requested))
            self.snapshot_timeouts.append(int(timeout))
            selected = rows if self.calls == 1 else rows[:1]
            if cb is not None:
                cb(selected)
                return []
            return selected

    api = PartialReplyApi()
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})
    fallback = np.asarray([90.0, 80.0], dtype=np.float64)

    first = quote_provider.fetch_shioaji_stock_snapshots(
        ["2330", "2317"], fallback, cache_ttl_seconds=15.0
    )
    second = quote_provider.fetch_shioaji_stock_snapshots(
        ["2330", "2317"], fallback, cache_ttl_seconds=0.0
    )

    assert first.available_count == 2
    assert second.available_count == 1
    assert second.available_mask.tolist() == [True, False]
    assert second.prices.tolist() == [101.0, 80.0]
    assert np.isnan(second.bid_prices[1])
    assert second.timestamps_ms[1] == 0
    assert second.exchange_timestamps_ms[1] == 0


def test_shioaji_limits_never_derive_from_panel_close_without_official_reference(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    contract = SimpleNamespace(code="2330")
    api = _FakeApi({"2330": contract})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})

    snapshot = quote_provider.fetch_shioaji_stock_snapshots(
        ["2330"],
        np.asarray([100.0], dtype=np.float64),
    )

    assert np.isnan(snapshot.reference_prices[0])
    assert np.isnan(snapshot.upper_limit_prices[0])
    assert np.isnan(snapshot.lower_limit_prices[0])


def test_shioaji_futures_snapshot_resolves_target_and_fetches_old_roll_contract(
    monkeypatch,
):
    logical = SimpleNamespace(code="TXFR1", target_code="TXFH6")
    current = SimpleNamespace(
        code="TXFH6",
        delivery_month="202608",
        delivery_date=None,
        last_trading_date=None,
    )
    previous = SimpleNamespace(
        code="TXFG6",
        delivery_month="202607",
        delivery_date=None,
        last_trading_date=None,
    )
    api = _FakeApi(
        {
            "TXFR1": logical,
            "TXFH6": current,
            "TXFG6": previous,
        }
    )
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)

    payload = quote_provider.fetch_shioaji_futures_snapshot(
        "TXFR1",
        additional_contract_codes=("TXFG6",),
    )

    assert payload["current_contract_code"] == "TXFH6"
    assert set(payload["quotes"]) == {"TXFH6", "TXFG6"}
    assert payload["quotes"]["TXFH6"]["bid"] == 100.5
    assert payload["quotes"]["TXFH6"]["ask"] == 101.0
    assert payload["quotes"]["TXFH6"]["delivery_month"] == "202608"
    assert payload["quotes"]["TXFG6"]["delivery_month"] == "202607"
    assert payload["source"].endswith("contract_v2_target")


def test_futures_snapshot_reconnects_once_after_session_not_established(monkeypatch):
    logical = SimpleNamespace(code="TXFR1", target_code="TXFH6")
    current = SimpleNamespace(code="TXFH6", delivery_month="202608")
    contracts = {"TXFR1": logical, "TXFH6": current}

    class DisconnectedApi(_FakeApi):
        def snapshots(self, contracts, timeout=30000, cb=None):
            raise RuntimeError("SessionNotEstablished")

    class FreshApi(_FakeApi):
        def __init__(self, *, simulation):
            assert simulation is True
            super().__init__(contracts)

        def login(self, **_kwargs):
            return None

    stale = DisconnectedApi(contracts)
    fresh: list[FreshApi] = []

    def new_api(*, simulation):
        api = FreshApi(simulation=simulation)
        fresh.append(api)
        return api

    monkeypatch.setenv("SHIOAJI_API_KEY", "test-key")
    monkeypatch.setenv("SHIOAJI_SECRET_KEY", "test-secret")
    _reset_shioaji_connection_state(monkeypatch)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", stale)
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=new_api))

    result = quote_provider.fetch_shioaji_futures_snapshot("TXFR1")
    assert stale.logged_out is True
    assert len(fresh) == 1
    assert result["current_contract_code"] == "TXFH6"


def test_shioaji_stock_snapshots_restore_only_executable_locked_limit_side(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    contracts = {
        code: SimpleNamespace(
            code=code,
            reference=100.0,
            limit_up=110.0,
            limit_down=90.0,
        )
        for code in ("LIMIT_UP", "LIMIT_DOWN", "NOT_LOCKED")
    }

    class LockedLimitApi(_FakeApi):
        def snapshots(self, requested_contracts, timeout=30000, cb=None):
            assert int(timeout) == 0
            self.batch_sizes.append(len(requested_contracts))
            rows = {
                "LIMIT_UP": SimpleNamespace(
                    code="LIMIT_UP",
                    open=100.0,
                    high=110.0,
                    low=100.0,
                    close=110.0,
                    total_volume=500.0,
                    buy_price=0.0,
                    sell_price=0.0,
                    buy_volume=1234.0,
                    sell_volume=0.0,
                ),
                "LIMIT_DOWN": SimpleNamespace(
                    code="LIMIT_DOWN",
                    open=100.0,
                    high=100.0,
                    low=90.0,
                    close=90.0,
                    total_volume=600.0,
                    buy_price=0.0,
                    sell_price=0.0,
                    buy_volume=0.0,
                    sell_volume=4321.0,
                ),
                "NOT_LOCKED": SimpleNamespace(
                    code="NOT_LOCKED",
                    open=100.0,
                    high=110.0,
                    low=99.0,
                    close=109.5,
                    total_volume=700.0,
                    buy_price=0.0,
                    sell_price=0.0,
                    buy_volume=999.0,
                    sell_volume=0.0,
                ),
            }
            selected = [rows[contract.code] for contract in requested_contracts]
            if cb is not None:
                cb(selected)
                return []
            return selected

    api = LockedLimitApi(contracts)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CONTRACTS", {})
    monkeypatch.setattr(quote_provider, "_SHIOAJI_STOCK_CACHE", {})

    snapshot = quote_provider.fetch_shioaji_stock_snapshots(
        list(contracts),
        np.full((len(contracts),), 100.0, dtype=np.float64),
    )

    np.testing.assert_allclose(snapshot.bid_prices[0], 110.0)
    assert np.isnan(snapshot.ask_prices[0])
    assert np.isnan(snapshot.bid_prices[1])
    np.testing.assert_allclose(snapshot.ask_prices[1], 90.0)
    assert np.isnan(snapshot.bid_prices[2])
    assert np.isnan(snapshot.ask_prices[2])
    assert "+locked_limit_book_repair" in snapshot.source
    assert snapshot.source.endswith("+nonblocking_batch_callbacks")


def test_prepare_tw_price_limits_persists_only_static_metadata(monkeypatch, tmp_path):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    calls: list[list[str]] = []

    def fake_mis(symbols, fallback_prices, **_kwargs):
        calls.append(list(symbols))
        count = len(symbols)
        return quote_provider.PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=count,
            reference_prices=np.full((count,), 100.0),
            upper_limit_prices=np.full((count,), 110.0),
            lower_limit_prices=np.full((count,), 90.0),
        )

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    first = quote_provider.prepare_tw_price_limit_snapshot(
        ["2330", "2317"],
        np.asarray([100.0, 100.0]),
        parquet_root=tmp_path,
        trading_date="2026-08-12",
    )
    cache_before = (tmp_path / "2026-08-12.parquet").stat()
    second = quote_provider.prepare_tw_price_limit_snapshot(
        ["2330", "2317"],
        np.asarray([100.0, 100.0]),
        parquet_root=tmp_path,
        trading_date="2026-08-12",
    )

    assert calls == [["2330", "2317"]]
    assert first["prepared_count"] == 2
    assert second["missing_count"] == 0
    assert (tmp_path / "2026-08-12.parquet").is_file()
    cache_after = (tmp_path / "2026-08-12.parquet").stat()
    assert (cache_before.st_ino, cache_before.st_mtime_ns, cache_before.st_ctime_ns) == (
        cache_after.st_ino, cache_after.st_mtime_ns, cache_after.st_ctime_ns
    )


def test_prepare_tw_price_limits_extension_preserves_prior_source_clock(monkeypatch, tmp_path):
    import polars as pl

    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    path = tmp_path / "2026-11-17.parquet"
    pl.DataFrame([{"trading_date": "2026-11-17", "symbol": "2330",
        "reference_price": 100.0, "upper_limit_price": 110.0,
        "lower_limit_price": 90.0, "prepared_at": "2026-11-17T08:00:00+08:00",
        "source": "twse_tpex:mis_static_limits"}]).write_parquet(path)

    def fake_mis(symbols, fallback_prices, **_kwargs):
        assert symbols == ["9960"]
        return quote_provider.PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis", available_count=1,
            reference_prices=np.asarray([40.1]), upper_limit_prices=np.asarray([44.1]),
            lower_limit_prices=np.asarray([36.1]))

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    receipt = quote_provider.prepare_tw_price_limit_snapshot(
        ["2330", "9960"], np.asarray([100.0, 40.1]),
        parquet_root=tmp_path, trading_date="2026-11-17")
    data = pl.read_parquet(path)
    assert receipt["missing_count"] == 0
    assert data.filter(pl.col("symbol") == "2330")["prepared_at"].item() == "2026-11-17T08:00:00+08:00"
    assert data.filter(pl.col("symbol") == "9960")["upper_limit_price"].item() == 44.1


def test_prepare_tw_price_limits_counts_only_requested_gaps(monkeypatch, tmp_path):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    calls = []

    def fake_mis(symbols, fallback_prices, **_kwargs):
        calls.append(list(symbols))
        # One unavailable requested symbol must not be hidden by unrelated
        # entries already cached for the same trading day.
        values = [np.nan if symbol == "9999" else 110.0 for symbol in symbols]
        return quote_provider.PriceSnapshot(prices=np.asarray(fallback_prices),
            source="twse_tpex:mis", available_count=len(symbols),
            reference_prices=np.full(len(symbols), 100.0),
            upper_limit_prices=np.asarray(values),
            lower_limit_prices=np.full(len(symbols), 90.0))

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    quote_provider.prepare_tw_price_limit_snapshot(["2330", "2317", "2454"],
        np.asarray([100.0, 100.0, 100.0]), parquet_root=tmp_path, trading_date="2026-08-12")
    path = tmp_path / "2026-08-12.parquet"
    before = path.stat()
    receipt = quote_provider.prepare_tw_price_limit_snapshot(["2330", "9999", "9999"],
        np.asarray([100.0, 100.0, 100.0]), parquet_root=tmp_path, trading_date="2026-08-12")
    after = path.stat()
    assert calls == [["2330", "2317", "2454"], ["9999"]]
    assert receipt["missing_count"] == 1
    assert (before.st_ino, before.st_mtime_ns, before.st_ctime_ns) == (
        after.st_ino, after.st_mtime_ns, after.st_ctime_ns
    )


@pytest.mark.parametrize("upper,lower", [(None, 90.0), (110.0, None), (90.0, 110.0), (0.0, 90.0)])
def test_prepare_tw_price_limits_retries_an_invalid_cached_pair(monkeypatch, tmp_path, upper, lower):
    import polars as pl

    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    pl.DataFrame([{"symbol": "2330", "reference_price": 100.0,
                   "upper_limit_price": upper, "lower_limit_price": lower}]).write_parquet(
                       tmp_path / "2026-08-12.parquet")
    calls = []

    def fake_mis(symbols, fallback_prices, **_kwargs):
        calls.append(list(symbols))
        return quote_provider.PriceSnapshot(prices=np.asarray(fallback_prices),
            source="twse_tpex:mis", available_count=1,
            reference_prices=np.asarray([100.0]), upper_limit_prices=np.asarray([110.0]),
            lower_limit_prices=np.asarray([90.0]))

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    receipt = quote_provider.prepare_tw_price_limit_snapshot(["2330"], np.asarray([100.0]),
        parquet_root=tmp_path, trading_date="2026-08-12")
    loaded, _ = quote_provider._load_prepared_tw_price_limits("2026-08-12")
    assert calls == [["2330"]]
    assert receipt["missing_count"] == 0
    assert loaded["2330"] == (100.0, 110.0, 90.0)


def test_prepare_tw_price_limits_does_not_use_wrong_session_cache_rows(monkeypatch, tmp_path):
    import polars as pl

    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    pl.DataFrame([{"symbol": "2330", "trading_date": "2026-08-11", "reference_price": 100.0,
                   "upper_limit_price": 110.0, "lower_limit_price": 90.0}]).write_parquet(
                       tmp_path / "2026-08-12.parquet")
    calls = []

    def fake_mis(symbols, fallback_prices, **_kwargs):
        calls.append(list(symbols))
        return quote_provider.PriceSnapshot(prices=np.asarray(fallback_prices),
            source="twse_tpex:mis", available_count=1,
            reference_prices=np.asarray([105.0]), upper_limit_prices=np.asarray([115.5]),
            lower_limit_prices=np.asarray([94.5]))

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    receipt = quote_provider.prepare_tw_price_limit_snapshot(["2330"], np.asarray([100.0]),
        parquet_root=tmp_path, trading_date="2026-08-12")
    loaded, _ = quote_provider._load_prepared_tw_price_limits("2026-08-12")
    assert calls == [["2330"]]
    assert receipt["missing_count"] == 0
    assert loaded["2330"] == (105.0, 115.5, 94.5)


def test_prepare_tw_price_limits_repairs_truncated_cache(monkeypatch, tmp_path):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    target = tmp_path / "2026-09-14.parquet"
    target.write_bytes(b"PAR1truncated")

    def fake_mis(symbols, fallback_prices, **_kwargs):
        count = len(symbols)
        return quote_provider.PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=count,
            reference_prices=np.full((count,), 100.0),
            upper_limit_prices=np.full((count,), 110.0),
            lower_limit_prices=np.full((count,), 90.0),
        )

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    receipt = quote_provider.prepare_tw_price_limit_snapshot(
        ["2330"],
        np.asarray([100.0]),
        parquet_root=tmp_path,
        trading_date="2026-09-14",
    )

    assert receipt["prepared_count"] == 1
    loaded, _ = quote_provider._load_prepared_tw_price_limits("2026-09-14")
    assert loaded["2330"] == (100.0, 110.0, 90.0)


def test_prepare_tw_price_limits_serializes_concurrent_builds(monkeypatch, tmp_path):
    monkeypatch.setenv("STOCKAGENT_TW_PRICE_LIMIT_ROOT", str(tmp_path))
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE_KEY", None)
    monkeypatch.setattr(quote_provider, "_TW_LIMIT_CACHE", {})
    fetch_started = threading.Event()
    release_fetch = threading.Event()
    calls: list[list[str]] = []

    def fake_mis(symbols, fallback_prices, **_kwargs):
        calls.append(list(symbols))
        fetch_started.set()
        assert release_fetch.wait(timeout=2.0)
        count = len(symbols)
        return quote_provider.PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=count,
            reference_prices=np.full((count,), 100.0),
            upper_limit_prices=np.full((count,), 110.0),
            lower_limit_prices=np.full((count,), 90.0),
        )

    monkeypatch.setattr(quote_provider, "fetch_tw_mis_last_prices", fake_mis)
    results: list[dict[str, object]] = []

    def prepare():
        results.append(
            quote_provider.prepare_tw_price_limit_snapshot(
                ["2330", "2317"],
                np.asarray([100.0, 100.0]),
                parquet_root=tmp_path,
                trading_date="2026-09-15",
            )
        )

    first = threading.Thread(target=prepare)
    second = threading.Thread(target=prepare)
    first.start()
    assert fetch_started.wait(timeout=2.0)
    second.start()
    release_fetch.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)

    assert not first.is_alive() and not second.is_alive()
    assert calls == [["2330", "2317"]]
    assert len(results) == 2
    assert all(result["missing_count"] == 0 for result in results)
