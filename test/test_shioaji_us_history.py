from contextlib import closing
from datetime import UTC, date, datetime
import json
from types import SimpleNamespace
from unittest.mock import Mock

import polars as pl
import pytest
import shioaji as sj
from downloader import download_shioaji_us_history as us
from downloader.finmind_us_calendar import cash_session_close


TZ = us.NEW_YORK


def test_production_permission_reason_does_not_include_native_text():
    error = ValueError("This API token does not have production permission: fixture-private")
    assert us.marketdata_login_failure(error) == "production_marketdata_permission_rejected"


def contracts(*codes):
    items = [
        SimpleNamespace(exchange=sj.Exchange.NYSE, code=code, region=sj.Region.US, security_type="STK")
        for code in codes
    ]
    return SimpleNamespace(contracts=SimpleNamespace(list=Mock(return_value=items)))


def bar(stamps, sessions):
    n = len(stamps)
    return SimpleNamespace(
        ts=stamps,
        Session=sessions,
        Open=[2.0] * n,
        High=[3.0] * n,
        Low=[1.0] * n,
        Close=[2.5] * n,
        Amount=[12.5] * n,
        Volume=[5] * n,
    )


def ticks(stamps):
    n = len(stamps)
    return SimpleNamespace(
        ts=stamps,
        close=[3.5] * n,
        volume=[1] * n,
        bid_price=[None] * n,
        bid_volume=[None] * n,
        ask_price=[None] * n,
        ask_volume=[None] * n,
        tick_type=[1] * n,
        session=[2] * n,
        updates_last=[True] * n,
        odd_lot=[True] * n,
    )


def test_dst_early_close_and_all_session_clock():
    assert us.us_cash_market_open(datetime(2026, 10, 30, 13, 30, tzinfo=UTC))
    assert not us.us_cash_market_open(datetime(2026, 11, 2, 13, 30, tzinfo=UTC))
    assert not us.us_cash_market_open(datetime(2026, 11, 26, 15, tzinfo=UTC))
    assert us.us_cash_market_open(datetime(2026, 11, 27, 17, 59, tzinfo=UTC))
    assert not us.us_cash_market_open(datetime(2026, 11, 27, 18, tzinfo=UTC))
    assert us.closed_head(datetime(2026, 11, 27, 19, 59, tzinfo=TZ)) == date(2026, 11, 25)
    assert us.closed_head(datetime(2026, 11, 27, 20, tzinfo=TZ)) == date(2026, 11, 27)
    assert cash_session_close(date(2028, 7, 3)).hour == 13
    with pytest.raises(ValueError):
        cash_session_close(date(2030, 10, 15))


def test_catalogue_union_and_disjoint_range_queries(tmp_path):
    with closing(us.open_queue(tmp_path)) as db:
        now = datetime(2026, 11, 29, 22, tzinfo=UTC)
        api = contracts("BRK.A", "ABC-D")
        us.inventory(db, api, now)
        api.contracts.list.assert_called_once_with("STK", region="US")
        us.seed(db, date(2026, 11, 27))
        us.seed(db, date(2026, 11, 27))
        assert [
            tuple(r)
            for r in db.execute(
                "SELECT start,end FROM work WHERE code='BRK.A' AND kind='kbars' ORDER BY start"
            )
        ] == [("2026-10-27", "2026-11-25"), ("2026-11-26", "2026-11-27")]
        assert not db.execute("SELECT 1 FROM work WHERE kind='ticks' AND start='2026-11-26'").fetchone()
        us.inventory(db, contracts("BRK.A", "ABC+"), now)
        us.seed(db, date(2026, 11, 30))
        assert dict(db.execute("SELECT code,current FROM contracts")) == {"BRK.A": 1, "ABC-D": 0, "ABC+": 1}
        assert db.execute("SELECT MIN(start) FROM work WHERE code='ABC+'").fetchone()[0] == str(us.FIRST)
        assert db.execute("SELECT MAX(end) FROM work WHERE code='ABC-D'").fetchone()[0] == "2026-11-27"
        with pytest.raises(us.Deferred):
            us.inventory(db, contracts(), now)
        assert db.execute("SELECT COUNT(*) FROM contracts WHERE current=1").fetchone()[0] == 2


def test_early_regular_admission_only_splits_contracts_already_requested(tmp_path):
    now = datetime(2026, 11, 27, 13, 5, tzinfo=TZ)
    head = us.closed_head(now)
    with closing(us.open_queue(tmp_path)) as db:
        us.inventory(db, contracts("A", "B"), now)
        us.seed(db, head)
        first = us.next_work(db, now, head)
        assert (first["kind"], first["code"], first["end"]) == ("regular", "A", "2026-11-27")
        frame = us.frame_from_sdk(bar([1795790100000000000], [sj.UsTradingSession.Regular]), "regular")
        us.commit_page(db, tmp_path, first, us.save_page(tmp_path, first, frame, now))
        us.seed(db, date(2026, 11, 27))
        assert set(
            map(tuple, db.execute("SELECT code,kind FROM work WHERE end='2026-11-27' AND kind!='ticks'"))
        ) == {("A", "regular"), ("A", "extended"), ("B", "kbars")}


def test_pages_keep_equal_timestamps_resume_without_calls_and_check_sha(tmp_path, monkeypatch):
    monkeypatch.setattr(us, "PAGE", 2)
    now = datetime(2026, 10, 28, 10, tzinfo=UTC)
    with closing(us.open_queue(tmp_path)) as db:
        us.inventory(db, contracts("BRK.A"), now)
        us.seed(db, us.FIRST)
        work = lambda: db.execute("SELECT * FROM work WHERE kind='ticks'").fetchone()
        first = work()
        receipt = us.save_page(tmp_path, first, us.frame_from_sdk(ticks([123, 123]), "ticks"), now)
        # Crash between durable file publication and the SQLite commit.
        assert us.retained_page(tmp_path, first) == receipt
        us.commit_page(db, tmp_path, first, receipt)
        second = work()
        assert second["offset"] == 2 and second["state"] == "pending"
        other = us.save_page(tmp_path, second, us.frame_from_sdk(ticks([123]), "ticks"), now)
        us.commit_page(db, tmp_path, second, other)
        assert work()["state"] == "complete"
        assert db.execute("SELECT SUM(rows) FROM pages").fetchone()[0] == 3
        (tmp_path / receipt["files"][0]["path"]).write_bytes(b"bad")
        with pytest.raises(ValueError, match="integrity"):
            us.retained_page(tmp_path, first)


def test_last_full_page_requires_empty_terminator(tmp_path, monkeypatch):
    monkeypatch.setattr(us, "PAGE", 2)
    now = datetime(2026, 10, 28, tzinfo=UTC)
    with closing(us.open_queue(tmp_path)) as db:
        us.inventory(db, contracts("A"), now)
        us.seed(db, us.FIRST)
        for frame, expected in ((us.frame_from_sdk(ticks([1, 2]), "ticks"), "pending"), (None, "complete")):
            task = db.execute("SELECT * FROM work WHERE kind='ticks'").fetchone()
            us.commit_page(db, tmp_path, task, us.save_page(tmp_path, task, frame, now))
            assert db.execute("SELECT state FROM work WHERE kind='ticks'").fetchone()[0] == expected


def test_raw_session_fields_and_regular_daily_do_not_mix_after_hours():
    moment = datetime(2026, 11, 30, 15, 40, tzinfo=UTC)
    ns = int(moment.timestamp()) * 1_000_000_000
    frame = us.frame_from_sdk(bar([ns, ns + 1, ns + 2], [1, 2, 3]), "kbars")
    daily = us.regular_daily(frame).to_dicts()
    assert len(daily) == 1 and daily[0]["trade_date"] == date(2026, 11, 30)
    assert (daily[0]["Volume"], daily[0]["bar_count"], daily[0]["Amount"]) == (5, 1, 12.5)
    assert us.regular_daily(frame.with_columns(pl.lit(None).alias("Amount")))["Amount"].item() is None
    with pytest.raises(ValueError, match="length"):
        payload = bar([ns], [2])
        payload.High = []
        us.frame_from_sdk(payload, "kbars")
    with pytest.raises(ValueError, match="duplicate"):
        us.frame_from_sdk(bar([ns, ns], [2, 2]), "kbars")


def test_installed_native_sdk_decodes_us_reply_fields_before_parquet():
    import msgpack

    stamp = 1795530660000000000
    kbar = sj.KBars.from_msgpack(msgpack.packb(vars(bar([stamp], [2])), use_bin_type=True))
    trades = sj.UsTicks.from_msgpack(msgpack.packb(vars(ticks([stamp, stamp])), use_bin_type=True))
    assert us.frame_from_sdk(kbar, "kbars").row(0, named=True)["Volume"] == 5
    raw = us.frame_from_sdk(trades, "ticks")
    assert raw["ts"].to_list() == [stamp, stamp] and raw["odd_lot"].to_list() == [True, True]
    assert raw["bid_price"].null_count() == 2


def test_closed_schedule_returns_before_native_login_or_creds(tmp_path, monkeypatch):
    control = tmp_path / "control"
    us.record_marketdata_access(control, "production_marketdata_permission_rejected")
    retained = (control / "marketdata_access.json").read_bytes()
    monkeypatch.setattr(us, "schedule_reason", lambda _: "us_regular_session")
    monkeypatch.setattr(sj, "Shioaji", lambda **_: pytest.fail("broker login during market hours"))
    root = tmp_path / "data"
    assert us.main(["--output-dir", str(root), "--control-dir", str(tmp_path / "control")]) == 0
    assert not root.exists()
    assert json.loads((tmp_path / "control/scheduler.json").read_text())["state"] == "us_regular_session"
    assert (control / "marketdata_access.json").read_bytes() == retained
    access = json.loads(retained)
    assert access["read_only"] and not access["market_data_response_verified"]


def test_parent_records_native_exit_without_reopening_a_broker_slot(tmp_path, monkeypatch):
    monkeypatch.setattr(sj, "Shioaji", lambda **_: pytest.fail("native failure reporter must stay offline"))
    assert us.main(["--control-dir", str(tmp_path), "--native-exit", "139"]) == 0
    report = json.loads((tmp_path / "scheduler.json").read_text())
    assert (report["state"], report["reason"], report["signal"]) == ("failed", "native_process_signal", 11)
    assert report["scheduler"] == us.SCHEDULER
    assert datetime.fromisoformat(report["next_check_at_utc"]) > datetime.fromisoformat(
        report["observed_at_utc"]
    )


def test_deferral_keeps_the_native_timer_due_time(tmp_path, monkeypatch):
    def deferred(_args):
        raise us.Deferred("production_marketdata_login_BadRequestError")

    monkeypatch.setattr(us, "scheduled_run", deferred)
    assert us.main(["--control-dir", str(tmp_path)]) == 75
    report = json.loads((tmp_path / "scheduler.json").read_text())
    next_check, eligible = us.next_wakes(datetime.fromisoformat(report["observed_at_utc"]))
    assert report["state"] == "deferred"
    assert report["scheduler"] == us.SCHEDULER
    assert report["reason"] == "production_marketdata_login_BadRequestError"
    assert report["next_check_at_utc"] == next_check.isoformat()
    assert report["next_eligible_timer_at_utc"] == (eligible.isoformat() if eligible else None)


def test_ambiguous_empty_requires_positive_control_and_quota(monkeypatch):
    budget = object.__new__(us.QuoteBudget)
    budget.api = SimpleNamespace(contracts=SimpleNamespace(get=lambda *a, **kw: object()))
    budget.confirmed = {}
    monkeypatch.setattr(budget, "traffic", lambda: None)
    monkeypatch.setattr(budget, "call", lambda *a, **kw: ticks([]))
    with pytest.raises(us.Deferred, match="us_source_unverified"):
        budget.verify_empty("ticks", us.FIRST)
    assert not budget.confirmed


def test_delayed_regular_release_does_not_block_other_dates_or_make_duplicate_calls(tmp_path):
    stamp = datetime(2026, 11, 27, 13, 1, tzinfo=TZ)
    head = us.closed_head(stamp)
    with closing(us.open_queue(tmp_path)) as db:
        us.inventory(db, contracts("A", "B"), stamp)
        us.seed(db, head)
        due = us.next_work(db, stamp, head)
        assert due["kind"] == "regular"
        until = datetime(2026, 11, 27, 18, 6, tzinfo=UTC)
        with db:
            db.execute(
                "INSERT INTO metadata VALUES('release:regular',?)",
                (json.dumps(["2026-11-27", until.isoformat()]),),
            )
        assert us.next_work(db, stamp, head)["kind"] == "kbars"
        assert us.next_work(db, until, head)["id"] == due["id"]


def test_nonempty_old_prefix_only_rechecks_missing_tail(tmp_path):
    now = datetime(2026, 11, 10, 2, tzinfo=UTC)
    head = us.closed_head(now)
    with closing(us.open_queue(tmp_path)) as db:
        us.inventory(db, contracts("A"), now)
        us.seed(db, head)
        work = us.next_work(db, now, head)
        assert work["start"] != work["end"]
        ns = int(datetime(2026, 10, 27, 14, tzinfo=UTC).timestamp()) * 1_000_000_000
        receipt = us.save_page(
            tmp_path, work, us.frame_from_sdk(bar([ns], [2]), "kbars"), now, tail_recheck=True
        )
        us.commit_page(db, tmp_path, work, receipt)
        assert list(
            map(tuple, db.execute("SELECT start,end FROM work WHERE state='pending' AND kind='kbars'"))
        ) == [(str(head), str(head))]
        assert db.execute("SELECT COUNT(*) FROM pages").fetchone()[0] == 1


def test_first_tick_capability_uses_one_existing_job_then_returns_to_minute_work(tmp_path):
    now = datetime(2026, 11, 10, 2, tzinfo=UTC)
    head = us.closed_head(now)
    with closing(us.open_queue(tmp_path)) as db:
        us.inventory(db, contracts("BRK.A", "C"), now)
        us.seed(db, head)
        first = us.next_work(db, now, head)
        assert first["kind"] == "kbars"
        ns = int(datetime(2026, 11, 9, 14, 31, tzinfo=UTC).timestamp()) * 1_000_000_000
        us.commit_page(
            db,
            tmp_path,
            first,
            us.save_page(tmp_path, first, us.frame_from_sdk(bar([ns], [2]), "kbars"), now),
        )
        probe = us.next_work(db, now, head)
        assert (probe["code"], probe["kind"], probe["end"]) == ("BRK.A", "ticks", str(head))
        us.commit_page(
            db, tmp_path, probe, us.save_page(tmp_path, probe, us.frame_from_sdk(ticks([ns]), "ticks"), now)
        )
        assert us.next_work(db, now, head)["kind"] == "kbars"


def test_shared_rate_and_traffic_guard_do_not_charge_or_issue_a_denied_query(tmp_path, monkeypatch):
    api = SimpleNamespace(
        usage=lambda: SimpleNamespace(bytes=90, limit_bytes=100),
        kbars=lambda *a, **kw: pytest.fail("broker called inside the live traffic reserve"),
    )
    budget = object.__new__(us.QuoteBudget)
    budget.api, budget.calls = api, 0
    budget.limiter = SimpleNamespace(wait=lambda: None)
    monkeypatch.setattr(budget, "check", lambda: None)
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_TRAFFIC_LEDGER_ROOT", str(tmp_path / "traffic"))
    with pytest.raises(us.Deferred, match="shared_traffic_reserve"):
        budget.call("kbars", SimpleNamespace(code="BRK.A"))
    assert budget.calls == 0 and not (tmp_path / "traffic").exists()


def test_us_schedule_names_real_timer_wake_and_the_next_admissible_window():
    next_check, eligible = us.next_wakes(datetime(2026, 12, 2, 2, 15, tzinfo=us.TAIPEI))
    assert next_check.astimezone(us.TAIPEI).isoformat() == "2026-12-02T03:05:00+08:00"
    assert eligible.astimezone(us.TAIPEI).isoformat() == "2026-12-02T05:00:20+08:00"


def test_region_and_symbol_punctuation_are_preserved_and_market_cannot_cross(tmp_path):
    now = datetime(2026, 11, 30, tzinfo=UTC)
    with closing(us.open_queue(tmp_path)) as db:
        api = contracts("BRK.A")
        api.contracts.list.return_value.append(
            SimpleNamespace(exchange="NASDAQ", code="BRK.A", region="US", security_type="STK")
        )
        us.inventory(db, api, now)
        assert set(map(tuple, db.execute("SELECT exchange,code FROM contracts"))) == {
            ("NYSE", "BRK.A"),
            ("NASDAQ", "BRK.A"),
        }
        api.contracts.list.return_value[0].region = "TW"
        with pytest.raises(ValueError, match="non-US"):
            us.inventory(db, api, now)
        assert db.execute("SELECT COUNT(*) FROM contracts WHERE current=1").fetchone()[0] == 2


def test_production_reader_fetches_all_sessions_resumes_pages_and_never_refetches(tmp_path, monkeypatch):
    observed = datetime(2026, 10, 28, 2, tzinfo=UTC)
    ns = int(datetime(2026, 10, 27, 14, 0, tzinfo=UTC).timestamp()) * 1_000_000_000

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed.astimezone(tz)

    class MarketData:
        def __init__(self):
            self.contracts = contracts("BRK.A").contracts
            self.contracts.get = lambda code, **kwargs: SimpleNamespace(code=code, **kwargs)
            self.calls = []
            self.logout_count = 0

        def set_event_callback(self, cb):
            pass

        def login(self, *, api_key, secret_key, subscribe_trade):
            assert api_key == "fixture" and secret_key == "fixture" and subscribe_trade is False

        def logout(self):
            self.logout_count += 1

        def usage(self):
            return SimpleNamespace(bytes=10, limit_bytes=1000)

        def kbars(self, contract, *, start, end, sessions, timeout):
            assert set(sessions) == {getattr(sj.UsTradingSession, s) for s in us.SESSIONS}
            self.calls.append(("kbars", start, end))
            return bar([ns], [sj.UsTradingSession.Regular])

        def ticks(self, contract, *, date, full, sessions, offset, timeout):
            assert full and len(sessions) == 4
            self.calls.append(("ticks", date, offset))
            return ticks([ns, ns] if offset == 0 else [ns + 1])

    client = MarketData()

    def connect(*, simulation):
        assert simulation is False
        return client

    monkeypatch.setattr(sj, "Shioaji", connect)
    monkeypatch.setattr(us, "datetime", FixedClock)
    monkeypatch.setattr(us, "schedule_reason", lambda _now: None)
    monkeypatch.setattr(us, "PAGE", 2)
    monkeypatch.setattr(us, "SharedRateLimiter", lambda *a, **k: SimpleNamespace(wait=lambda: None))
    monkeypatch.setenv("STOCKAGENT_SHIOAJI_TRAFFIC_LEDGER_ROOT", str(tmp_path / "traffic"))
    monkeypatch.delenv("SHIOAJI_API_KEY", raising=False)
    monkeypatch.delenv("SHIOAJI_SECRET_KEY", raising=False)
    env = tmp_path / "credentials"
    env.write_text("SHIOAJI_API_KEY=fixture\nSHIOAJI_SECRET_KEY=fixture\n")
    root = tmp_path / "market"
    args = [
        "--output-dir",
        str(root),
        "--control-dir",
        str(tmp_path / "status"),
        "--lock",
        str(tmp_path / "broker.lock"),
        "--env-file",
        str(env),
        "--max-seconds",
        "60",
    ]
    assert us.main([*args, "--max-calls", "2"]) == 0
    assert us.main(args) == 0
    called = list(client.calls)
    assert called == [
        ("kbars", str(us.FIRST), str(us.FIRST)),
        ("ticks", str(us.FIRST), 0),
        ("ticks", str(us.FIRST), 2),
    ]
    assert us.main(args) == 0 and client.calls == called and client.logout_count == 2
    status = json.loads((root / "summary.json").read_text())
    assert status["state"] == "no_due_queries" and status["stored"]["ticks"]["rows"] == 3
    from scripts.check_downloader_functions import shioaji_us_readback

    assert shioaji_us_readback(root, "kbars")["state"] == "passed"
    assert shioaji_us_readback(root, "ticks")["state"] == "passed"
    with closing(us.open_queue(root)) as db:
        assert us.audit_stored(db, root) == (3, 0)
        page = db.execute("SELECT * FROM work WHERE kind='ticks'").fetchone()
        (us.page_base(root, dict(page, offset=0)).with_suffix(".parquet")).write_bytes(b"broken")
        assert us.audit_stored(db, root) == (2, 1)
    assert us.main(args) == 0
    assert client.calls[len(called) :] == [("ticks", str(us.FIRST), 0), ("ticks", str(us.FIRST), 2)]
    assert (
        root / "parts" / "ticks" / "exchange=NYSE" / "symbol=BRK.A" / "2026-10-27_2026-10-27" / "repair-1"
    ).is_dir()
