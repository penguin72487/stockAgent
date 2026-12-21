from __future__ import annotations

from collections import Counter
from copy import deepcopy
from datetime import UTC, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path

import pytest
import polars as pl

from stockagent.live import data_monitor_dashboard as dashboard
from stockagent.live.data_monitor_dashboard import (
    build_data_monitor_public_status,
    build_data_monitor_feature_inventory,
    build_tw_public_monitor_status,
)


def test_fred_wave_persists_between_batches_and_accepts_zero_new_segments(tmp_path):
    instant = datetime(2026, 12, 6, 15, tzinfo=UTC)
    state = tmp_path / 'data_openBB/_state'
    state.mkdir(parents=True)
    path = state / 'l1_compaction_attempt_latest.json'
    status = {'l1_compaction': {'generated_at_utc': instant.isoformat(), 'fred_query_published': True}}
    def get_wave():
        return next(r for r in dashboard._targeted_recovery_sources(tmp_path, now=instant, openbb=status)
                    if r['id'] == 'openbb:fred-l1-wave')
    path.write_text(json.dumps({'state': 'running', 'phase': 'manifest_open'}))
    assert get_wave()['status'] == 'waiting'
    path.write_text(json.dumps({'state': 'completed', 'publication_stage': 'status_published',
        'concurrent_acquisition_endpoint': 'economy.fred_series', 'started_at_utc': instant.isoformat(),
        'finished_at_utc': instant.isoformat(), 'new_segments': 0}))
    row = get_wave()
    assert (row['status'], row['eta']['state'], row['coverage']) == ('current', 'complete', None)


def test_fred_request_eta_keeps_observed_pauses_and_a_separate_quota_floor(tmp_path):
    now = datetime(2026,12,7,0,tzinfo=UTC)
    directory=tmp_path/'data_openBB/_state'
    directory.mkdir(parents=True)
    (directory/'provider_scheduler.json').write_text(json.dumps({'providers':{'fred':{'requests_per_second':2}}}))
    work={'mode':'fred_release_incremental_v1','observation_status':{'success':{'tasks':3600},'pending':{'tasks':7200}},
          'catalog_page_status':{'success':1},'previous_observation_sample':{'at_utc':(now-timedelta(minutes=10)).isoformat(),'resolved':3550},
          'observation_samples':[{'at_utc':(now-timedelta(hours=1)).isoformat(),'resolved':0}]}
    def read():
        (directory/'fred_incremental_plan.json').write_text(json.dumps({'updated_at_utc':now.isoformat(),'datasets':[work]}))
        return next(r['eta'] for r in dashboard._targeted_recovery_sources(tmp_path,now=now,openbb={})
                    if r['id']=='openbb:fred-incremental')
    eta=read()
    assert dashboard._parse_time(eta['estimated_complete_at_utc'])==now+timedelta(hours=2)
    assert dashboard._parse_time(eta['earliest_complete_at_utc'])==now+timedelta(hours=1)
    assert '每秒 0.08' in eta['basis']
    work['observation_samples']=[]
    work['previous_observation_sample']['resolved']=3600
    assert read()['estimated_complete_at_utc'] is None


def test_fred_backlog_uses_only_published_files_and_includes_time_between_publications(tmp_path):
    instant = datetime(2026, 12, 6, 15, tzinfo=UTC)
    catalog = {'generated_at_utc': instant.isoformat(), 'fred_query_published': True,
        'fred_workload': {'compacted_files': 600, 'success_files': 1000, 'pending_files': 400, 'pending_rows': 2000},
        'fred_previous_publication': {'at_utc': (instant-timedelta(minutes=10)).isoformat(), 'files': 500}}
    def rows():
        return {x['id']:x for x in dashboard._targeted_recovery_sources(tmp_path, now=instant, openbb={'l1_compaction':catalog})}
    row = rows()['openbb:fred-l1-backlog']
    assert dashboard._market_category(row) == 'macro'
    assert row['coverage']['ratio'] == 0.6
    assert row['eta']['remaining_seconds'] == 2400
    assert '2,000' in row['status_label']
    catalog['fred_workload']['success_files'] = 1600
    assert 'openbb:fred-l1-backlog' not in rows()


def test_binance_phase_requires_current_owner_and_matching_inventory(tmp_path):
    instant = datetime(2026, 12, 6, 15, tzinfo=UTC)
    directory = tmp_path / 'operations' / ('a'*16 + '-' + 'b'*32)
    owner = {'state': 'processing', 'attempt_id': 'c'*32, 'started_at_utc': instant.isoformat()}
    journal = {'datasets': {'binance': owner}, 'plan_sha256': 'e'*64,
               'runtime_owner': {'active_dataset': 'finlab-research', 'active_attempt_id': 'd'*32}}
    files = {tmp_path/'current.json': {'contract': 'all_catalog_incremental_migration_v1',
             'operation_directory': str(directory), 'plan_sha256': 'e'*64}, directory/'progress.json': journal,
             directory/'publication/binance.json': {'attempt_id': 'c'*32, 'dataset': 'binance',
             'stage': 'routing_and_hashing', 'files_routed': 15, 'files_total': 80, 'observed_at_utc': instant.isoformat()}}
    def row():
        return dashboard._binance_publication_row(tmp_path, instant, lambda p: files.get(p, {}))
    assert row()['status'] == 'waiting' and row()['coverage'] is None
    files[directory/'publication/finlab-research.json'] = {'dataset': 'finlab-research', 'attempt_id': 'd'*32,
        'stage': 'routing_and_hashing', 'files_routed': 50, 'files_total': 100, 'observed_at_utc': instant.isoformat()}
    files[directory/'publication/finlab-research.phases.json'] = {'dataset': 'finlab-research', 'attempt_id': 'd'*32,
        'phases': {'routing_and_hashing': {'first_observed_at_utc': (instant-timedelta(minutes=2)).isoformat()}}}
    waiting = row()
    assert 'FinLab' in waiting['status_label'] and waiting['eta']['estimated_complete_at_utc'] is None
    assert dashboard._parse_time(waiting['eta']['predecessor_phase_complete_at_utc']) == instant + timedelta(minutes=2)
    journal['runtime_owner'] = {'active_dataset': 'binance', 'active_attempt_id': 'c'*32}
    assert row()['status'] == 'updating' and row()['coverage']['current'] == 15
    owner.update(state='migration_committed', snapshot_id='fixed', manifest_sha256='f'*64)
    proof = {'contract': 'stockagent.dataset_migration_commit.v1', 'dataset': 'binance', 'source_files': 80,
             'encoded_members_present_at_expected_size': True, 'snapshot_id': 'fixed', 'manifest_sha256': 'f'*64}
    files[directory/'migration-commits/binance.json'] = proof
    assert row()['status'] == 'waiting'
    proof.update(inventory_sha256='a'*64)
    assert row()['status'] == 'current'


def test_cold_install_keeps_measured_work_and_finmind_capacity_is_a_wait(tmp_path):
    now = datetime(2026, 12, 7, tzinfo=UTC)
    phase = {'stage':'installing_sealed_source_batch', 'small_pack_work':{'completed_bytes':250,'total_bytes':1000}}
    label, done, total, unit = dashboard._cold_phase_measurement(phase)
    assert '安裝冷庫物件' in label and (done,total,unit) == (250,1000,'bytes')
    storage = tmp_path/'complement'
    storage.mkdir()
    path = storage/'status.json'
    source = {'state':'disk_guard','observed_at_utc':now.isoformat(),'series':{'USStockPriceMinute':{
        'target':100,'complete':61,'observed_empty':33}}}
    path.write_text(json.dumps(source))
    def row():
        return next(r for r in dashboard._finmind_complement_sources(tmp_path,now=now,service={'active':True})
                    if r['id']=='finmind:USStockPriceMinute')
    assert row()['status']=='waiting' and '尚有 6 個分區' in row()['status_label']
    source['series']['USStockPriceMinute']['not_entitled'] = 1
    path.write_text(json.dumps(source))
    assert row()['status']=='degraded'


def test_accepted_fred_long_shows_historical_coverage_and_stale_receipt(tmp_path):
    root = tmp_path / "data_openBB/compact_l1/economy/fred_series/long_v1"
    root.mkdir(parents=True)
    instant = datetime(2026, 11, 24, tzinfo=UTC)
    contract = "openbb_l1_fred_long_v1"
    (root / "progress.json").write_text(json.dumps({
        "contract": contract, "state": "ready", "observed_at_utc": instant.isoformat(),
        "source_rows_total": 100, "source_rows_complete": 100,
        "source_segments_total": 2, "source_segments_complete": 2,
    }))
    head = {"contract": contract, "rows": 100, "source_segments": 2,
            "first_date": "2000-01-01", "last_date": "2026-07-18"}
    (root / "current.json").write_text(json.dumps(head))
    openbb = {"l1_compaction": {"generated_at_utc": instant.isoformat(), "fred_query_published": True}}
    rows = dashboard._targeted_recovery_sources(tmp_path, now=instant + timedelta(days=1), openbb=openbb)
    fred = next(row for row in rows if row["id"] == "openbb:fred-long")
    assert fred["status"] == "stale"
    assert fred["data_through"] == "2026-07-18"
    assert fred["record_stats"]["count"] == 100
    assert fred["eta"]["estimated_complete_at_utc"] is None
    assert dashboard._operation_state(fred, {
        "automatic_update": True, "next_run_at_utc": (instant + timedelta(days=1, minutes=1)).isoformat(),
    })[:2] == ("catching_up", "scheduled")

    (root / "current.json").write_text(json.dumps({**head, "rows": 99}))
    rows = dashboard._targeted_recovery_sources(tmp_path, now=instant, openbb=openbb)
    assert next(row for row in rows if row["id"] == "openbb:fred-long")["status"] == "waiting"


def test_tej_option_monitor_separates_scope_from_received_batches(tmp_path, monkeypatch):
    from stockagent.live import tej_dashboard

    instant = datetime(2026, 11, 26, 6, 24, tzinfo=UTC)
    stage = tmp_path / "artifacts/markets/tej_options_20261124_v1"
    stage.mkdir(parents=True)
    (stage / "batch_progress.json").write_text(json.dumps({
        "contract": "tej_finite_option_archive_batches_v1", "observed_at_utc": instant.isoformat(),
        "days_registered": 3, "days_total": 20, "current_day": "2026-09-23",
        "registered_requests": {"2026-09-24": "a" * 64},
    }))
    monkeypatch.setattr(tej_dashboard, "option_archive_queue_progress", lambda *_: {
        "batches": 56, "accepted": 10, "empty": 2, "exported_rows": 993,
        "running": False, "remaining_service_seconds": 13696.3,
    })
    rows = {row["id"]: row for row in dashboard._targeted_recovery_sources(tmp_path, now=instant, openbb={})}
    scope, market = rows["tej:option-axis-verification"], rows["tej:option-market-batches"]
    assert (scope["coverage"]["current"], scope["coverage"]["total"]) == (3, 20)
    assert scope["eta"]["remaining_seconds"] is None
    assert (market["coverage"]["current"], market["coverage"]["total"]) == (10, 56)
    assert market["record_stats"]["count"] == 993 and "2 批為來源明示空回" in market["detail"]
    assert market["eta"]["remaining_seconds"] == 13697
    assert market["eta"]["estimated_complete_at_utc"] is None

    raw = tmp_path / "data_tej/raw"
    raw.mkdir(parents=True)
    dates = {f"2026-09-{day}": "a" * 64 for day in (24, 29, 30)}
    for number, (day, seconds) in enumerate(zip(dates, (500, 560, 530), strict=True)):
        task = "b" * 24
        attempt = f"{task}-{number:032x}"
        (stage / f"tej_finite_option_axis_{day.replace('-', '')}_live_readback_v1.json").write_text(json.dumps({
            "contract": "tej_finite_company_date_axis_independent_readback_v1", "date": day,
            "date_menu_contains_day": True, "query_attempt_id": attempt,
        }))
        (raw / f"{attempt}.json.flow.json").write_text(json.dumps({
            "contract": "tej_monotonic_windows_full_flow_v1", "action": "plan",
            "task_id": task, "windows_bridge_seconds": seconds,
        }))
    measured = dashboard._tej_option_axis_eta(stage, {"registered_requests": dates, "days_total": 20},
                                              raw, checking=False, complete=False)
    assert measured["remaining_seconds"] == 17 * 530
    assert measured["estimated_complete_at_utc"] is None
    (raw.parent / "worker_status.json").write_text(json.dumps({"state": "running"}))
    monkeypatch.setattr(tej_dashboard, "_worker_alive", lambda *_: True)
    latest_data_receipt = instant - timedelta(minutes=4)
    monkeypatch.setattr(tej_dashboard, "option_archive_queue_progress", lambda *_: {
        "batches": 56, "accepted": 10, "active_batches": 46, "exported_rows": 993,
        "running": True, "remaining_service_seconds": 13696.3,
        "latest_data_receipt_at_utc": latest_data_receipt.isoformat(),
        "recent_completion_times": [(instant - timedelta(minutes=n)).isoformat() for n in (20, 14, 8, 2)],
    })
    rows = {row["id"]: row for row in dashboard._targeted_recovery_sources(tmp_path, now=instant, openbb={})}
    assert rows["tej:option-market-batches"]["eta"]["remaining_seconds"] == 46 * 360
    assert dashboard._parse_time(rows["tej:option-market-batches"]["latest_at_utc"]) == latest_data_receipt


def test_etf_history_uses_its_live_timer_and_reports_source_blocks_separately():
    now = datetime(2026, 12, 6, 4, 19, tzinfo=UTC)
    row = {"id": "tw-public:mops_etf_quarterly_filing_holdings", "category": "tw_research_platform",
           "status": "partial", "eta": {"state": "phase_estimate"}}
    sources = {
        "tw_public_catalogs": {"timer_active": True, "next_run_at_utc": (now + timedelta(hours=12)).isoformat()},
        "tw_public_etf_history": {"timer_active": True, "next_run_at_utc": (now + timedelta(seconds=15)).isoformat()},
    }
    scheduled = dashboard._automation_for_row(row, now=now, refresh_services=sources)
    assert scheduled["service_keys"] == ["tw_public_etf_history"]
    assert dashboard._parse_time(scheduled["next_run_at_utc"]) == now + timedelta(seconds=15)
    assert dashboard._operation_state(row, scheduled)[:2] == ("catching_up", "scheduled")
    sources["tw_public_etf_history"]["active"] = True
    running = dashboard._automation_for_row(row, now=now, refresh_services=sources)
    assert dashboard._operation_state(row, running)[:2] == ("catching_up", "running")
    source_blocked = {**row, "eta": {"state": "blocked", "basis": "官方原件識別失敗"}}
    assert dashboard._operation_state(source_blocked, running) == ("unable", "blocked", "官方原件識別失敗")
    assert dashboard._operation_state(
        {**row, "eta": {"state": "waiting_source_lock"}}, running)[:2] == ("catching_up", "waiting")


@pytest.mark.parametrize("pdf", [True, False])
def test_etf_backfill_uses_execution_eta_when_receipts_stop_advancing(pdf):
    finished = datetime(2026, 11, 26, 5, 50, tzinfo=UTC)
    work = {"recent_rounds": [
        {"observed_at_utc": stamp.isoformat(), "advanced": 100, "attempted": 100, "elapsed_seconds": 60}
        for stamp in (finished - timedelta(minutes=9), finished)
    ]}
    assert dashboard._etf_history_eta(work, 500, finished, pdf=pdf)["estimated_complete_at_utc"]
    stalled = dashboard._etf_history_eta(work, 500, finished + timedelta(minutes=17), pdf=pdf)
    assert stalled["remaining_seconds"] == 300
    assert stalled["estimated_complete_at_utc"] is None
    resumed = finished + timedelta(minutes=30)
    work["recent_rounds"].append({"observed_at_utc": resumed.isoformat(), "advanced": 100,
                                  "attempted": 100, "elapsed_seconds": 60})
    estimate = dashboard._etf_history_eta(work, 500, resumed, pdf=pdf)
    assert estimate["remaining_seconds"] == (2700 if pdf else 300)
    assert bool(estimate["estimated_complete_at_utc"]) is pdf


def test_yuanta_eta_uses_resumed_throughput_after_a_timeout_burst():
    now = datetime(2026, 11, 27, 15, 30, tzinfo=UTC)
    work = {"recent_rounds": [
        {"observed_at_utc": (now - timedelta(minutes=i * 3)).isoformat(),
         "advanced": good, "attempted": 100, "elapsed_seconds": 180}
        for i, good in ((2, 10), (1, 85), (0, 95))
    ]}
    estimate = dashboard._etf_history_eta(work, 180, now, pdf=False)
    assert estimate["remaining_seconds"] == 360
    assert estimate["estimated_complete_at_utc"]


def test_etf_pdf_eta_does_not_extrapolate_a_confirmed_missing_source():
    now = datetime(2026, 11, 27, 15, 30, tzinfo=UTC)
    work = {"source_not_found": 2, "recent_rounds": [
        {"observed_at_utc": now.isoformat(), "advanced": 1, "attempted": 2, "elapsed_seconds": 60}
    ]}
    unavailable = dashboard._etf_history_eta(work, 2, now, pdf=True)
    assert unavailable["state"] == "waiting_publication"
    assert unavailable["estimated_complete_at_utc"] is None
    assert dashboard._etf_history_eta(work, 3, now, pdf=True)["remaining_seconds"] == 540


def test_etf_source_lock_wait_retains_its_reason_in_public_eta():
    now = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
    row = {"eta": {"state": "waiting_source_lock", "estimated_complete_at_utc": now.isoformat()}}
    dashboard._normalize_eta(row, operation="waiting_publication", execution="scheduled", now=now)
    assert row["eta"]["state"] == "waiting_source_lock"
    assert row["eta"]["estimated_complete_at_utc"] is None


def test_stock_stream_window_uses_official_closure_not_weekday(tmp_path: Path) -> None:
    pl.DataFrame({
        "Name": ["中秋節", "孔子誕辰紀念日/ 教師節"],
        "Date": ["1150925", "1150928"],
        "_dataset": ["twse_api_holidayschedule_holidayschedule"] * 2,
        "_source": ["TWSE OpenAPI"] * 2,
        "_as_of_date": ["2026-09-16"] * 2,
    }).write_parquet(tmp_path / "twse_api_holidayschedule_holidayschedule.parquet")
    observed = datetime(2026, 9, 25, 1, tzinfo=UTC)
    window = dashboard._stock_stream_window(observed, parquet_root=tmp_path)
    assert window["today_status"] == "closed"
    assert window["state"] == "waiting"
    assert window["starts_at_utc"] == "2026-09-29T00:45:00Z"


def test_tej_catalog_remains_listed_when_detailed_metadata_times_out(tmp_path, monkeypatch):
    import sqlite3
    from stockagent.live import tej_dashboard

    root = tmp_path / 'data_tej'
    root.mkdir()
    with sqlite3.connect(root / 'queue.sqlite3') as con:
        con.execute('CREATE TABLE tables (table_id TEXT, smart_id TEXT, name TEXT, category TEXT, phase TEXT, frequency TEXT)')
        con.executemany('INSERT INTO tables VALUES (?,?,?,?,?,?)', [
            ('a', 'Derivatives', 'Options', 'options', 'P1', 'daily'),
            ('b', 'Stocks', 'Financials', 'financials', 'P2', 'quarterly'),
        ])
    monkeypatch.setattr(tej_dashboard, 'build_tej_public_status',
                        lambda *_args, **_kwargs: {'state': 'metadata_unavailable', 'tables': []})
    rows = dashboard._tej_sources(tmp_path, now=datetime.now(UTC))
    assert {r['id'] for r in rows} == {'tej:a', 'tej:b'}
    assert all(r['status'] == 'degraded' and r['rows'] is None and r['coverage'] is None for r in rows)
    assert all(r['record_stats']['state'] == 'metadata_unavailable' and
               r['eta']['estimated_complete_at_utc'] is None for r in rows)
    assert all(r['registry_alias'] for r in rows)
    assert next(r for r in rows if r['id'] == 'tej:a')['market_category'] == 'taiwan_derivatives'


def test_tej_catalog_fallback_does_not_invent_rows_if_catalog_is_unreadable(tmp_path, monkeypatch):
    import sqlite3
    from stockagent.live import tej_dashboard

    monkeypatch.setattr(tej_dashboard, 'build_tej_public_status',
                        lambda *_args, **_kwargs: {'state': 'metadata_unavailable', 'tables': []})
    monkeypatch.setattr(tej_dashboard, '_read', lambda *_args: (_ for _ in ()).throw(sqlite3.OperationalError('busy')))
    assert dashboard._tej_sources(tmp_path, now=datetime.now(UTC)) == []


def test_tej_partial_catalog_retains_only_proven_outstanding_history(tmp_path, monkeypatch):
    import sqlite3
    from stockagent.live import tej_dashboard
    root = tmp_path / 'data_tej'
    root.mkdir()
    cache = tmp_path / 'catalog.json'
    path = root/'queue.sqlite3'
    with sqlite3.connect(path) as con:
        con.executescript('''
            CREATE TABLE tables(table_id,smart_id,name,category,phase,frequency);
            CREATE TABLE tasks(task_id,table_id,state,scope_contract);
            CREATE TABLE meta(key,value);
            CREATE TABLE tej_incremental_tasks(task_id);
            INSERT INTO meta VALUES('editable_scope_contract','editable_source_scope_v1');
            INSERT INTO tej_incremental_tasks VALUES('increment');
            ALTER TABLE tables ADD COLUMN state;
        ''')
        con.executemany('INSERT INTO tables VALUES(?,?,?,?,?,?,?)', [(key,key,key,'stocks','P1','daily',
                        'needs_review' if key == 'catalog' else 'ready') for key in ['open','increment','legacy','done','catalog']])
        con.executemany('INSERT INTO tasks VALUES(?,?,?,?)', [
            ('open','open','blocked','editable_source_scope_v1'), ('increment','increment','blocked','editable_source_scope_v1'),
            ('legacy','legacy','blocked','old'), ('done','done','complete','editable_source_scope_v1')])
    monkeypatch.setattr(tej_dashboard, 'build_tej_public_status', lambda *a, **kw: {'state':'metadata_unavailable'})
    def rows():
        return {r['id']:r for r in dashboard._tej_sources(tmp_path, now=datetime.now(UTC), catalog_snapshot=cache)}
    assert {k for k,v in rows().items() if not v['registry_alias']} == {'tej:open', 'tej:catalog'}
    with monkeypatch.context() as m:
        def busy(*args):
            raise sqlite3.OperationalError('busy')
        m.setattr(tej_dashboard, '_read', busy)
        row = rows()['tej:open']
        assert not row['registry_alias'] and row['coverage'] is None and '上次核對' in row['status_label']
    with sqlite3.connect(path) as con:
        con.execute("UPDATE tasks SET state='complete' WHERE task_id='open'")
        con.execute("UPDATE tables SET state='ready' WHERE table_id='catalog'")
    assert all(row['registry_alias'] for row in rows().values())


def test_stock_stream_window_unknown_calendar_does_not_invent_next_open(tmp_path: Path) -> None:
    window = dashboard._stock_stream_window(
        datetime(2026, 9, 29, 1, tzinfo=UTC), parquet_root=tmp_path,
    )
    assert window["state"] == "calendar_unverified"
    assert window["starts_at_utc"] is None


def test_minute_timer_skips_official_holiday_not_just_weekend(monkeypatch: pytest.MonkeyPatch) -> None:
    from stockagent.live.market_status import TwStockDayDecision
    holiday = datetime(2026, 9, 28, tzinfo=UTC).date()
    monkeypatch.setattr(
        dashboard, "tw_stock_day_decision",
        lambda day, **_kwargs: TwStockDayDecision(
            "closed" if day == holiday else "scheduled_open", "fixture official calendar"
        ),
    )
    profile = dashboard._AUTOMATION_PROFILES["group:tw-minute-source-cold"]
    next_run = dashboard._next_declared_calendar(
        profile, datetime(2026, 9, 27, 10, tzinfo=UTC),
    )
    assert next_run == datetime(2026, 9, 29, 6, 45, tzinfo=UTC)


@pytest.mark.parametrize('observed,calendar_unknown,expected_state', [
    (datetime(2026, 9, 28, 9, tzinfo=UTC), False, 'current'),
    (datetime(2026, 9, 29, 5, 59, tzinfo=UTC), False, 'current'),
    (datetime(2026, 9, 29, 6, tzinfo=UTC), False, 'stale'),
    (datetime(2026, 9, 28, 9, tzinfo=UTC), True, 'unknown'),
])
def test_finmind_free_freshness_uses_release_session_not_72_wall_hours(
    tmp_path, monkeypatch, observed, calendar_unknown, expected_state,
):
    from stockagent.live.market_status import TwStockDayDecision
    root = tmp_path / 'data_finmind'
    root.mkdir()
    (root / 'status.json').write_text(json.dumps({
        'state': 'current', 'series': {'TaiwanVariousIndicators5Seconds': {
            'total': 5, 'complete': 5, 'last_complete_date': '2026-09-24', 'rows': 500,
            'last_receipt_at_utc': '2026-09-26T12:06:37Z',
        }}}))
    monkeypatch.setattr(dashboard, 'tw_stock_day_decision', lambda day, **_kw:
                        TwStockDayDecision('unknown' if calendar_unknown else
                                           'closed' if '2026-09-25' <= day.isoformat() <= '2026-09-28'
                                           else 'actual_open', 'fixture official session'))
    rows = dashboard._finmind_free_sources(tmp_path, now=observed, service={'active': True})
    row = next(row for row in rows if row['id'] == 'finmind:TaiwanVariousIndicators5Seconds')
    assert row['freshness']['state'] == expected_state
    assert row['freshness']['threshold_seconds'] is None
    assert row['coverage']['ratio'] == 1
    enriched = dashboard._enrich_and_sort_rows([row], now=observed, refresh_services={})[0]
    if expected_state == 'current':
        assert enriched['operation_state'] == 'complete'
        assert enriched['acquisition_progress']['preparing_for_date'] == '2026-09-29'
    else:
        assert enriched['operation_state'] != 'complete'


def test_finmind_sponsor_progress_explains_verified_non_sessions(tmp_path: Path) -> None:
    sponsor = tmp_path / "sponsor"
    sponsor.mkdir()
    (sponsor / "status.json").write_text(json.dumps({
        "state": "running", "observed_at_utc": "2026-09-25T23:00:00Z",
        "session_policy": {"state": "receipt_verified"},
        "series": {"TaiwanStockPrice": {
            "target": 2, "complete": 1, "observed_empty": 0,
            "failed": 0, "blocked": 0, "non_session": 1,
        }},
    }), encoding="utf-8")

    rows = dashboard._finmind_sponsor_sources(
        tmp_path, now=datetime(2026, 9, 25, 23, 0, 30, tzinfo=UTC)
    )
    price = next(row for row in rows if row["id"] == "finmind:sponsor:TaiwanStockPrice")

    assert price["coverage"]["current"] == 1
    assert price["coverage"]["total"] == 2
    assert "已驗證非交易日排除 1" in price["status_label"]


def test_finmind_daily_release_uses_checked_partition_not_recent_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from stockagent.live.market_status import TwStockDayDecision

    observed = datetime(2026, 9, 25, 11, tzinfo=UTC)  # 19:00 Taipei
    sponsor_root = tmp_path / "sponsor"
    sponsor_root.mkdir()
    (sponsor_root / "status.json").write_text(json.dumps({
        "state": "running", "observed_at_utc": observed.isoformat(),
        "active_tasks": [],
        "series": {"TaiwanStockPrice": {
            "target": 1, "complete": 1, "last_checked_partition": "2026-09-24",
            "last_attempt_at_utc": observed.isoformat(),
        }},
    }), encoding="utf-8")
    monkeypatch.setattr(
        dashboard, "tw_stock_day_decision",
        lambda *_args, **_kwargs: TwStockDayDecision("scheduled_open", "official calendar"),
    )
    price = next(row for row in dashboard._finmind_sponsor_sources(tmp_path, now=observed)
                 if row["id"] == "finmind:sponsor:TaiwanStockPrice")
    enriched = dashboard._enrich_and_sort_rows(
        [price], now=observed, refresh_services={},
    )[0]
    assert enriched["freshness"]["state"] == "current"
    assert enriched["publication"]["expectation"]["state"] == "due_inferred"
    assert enriched["operation_state"] == "catching_up"


def test_runtime_progress_uses_latest_modified_log_not_filename(tmp_path: Path) -> None:
    logs = tmp_path / "artifacts/daily_downloader/registered_intraday"
    logs.mkdir(parents=True)
    old_name = logs / "registered-intraday-20260920.log"
    new_name = logs / "registered-intraday-20260921.log"
    old_name.write_text("download:bybit: 20%|#| 2/10 [00:10<00:40, 1.0it/s]\n")
    new_name.write_text("download:bybit: 10%|#| 1/10 [00:10<01:30, 1.0it/s]\n")
    os.utime(old_name, ns=(3_000_000_000, 3_000_000_000))
    os.utime(new_name, ns=(2_000_000_000, 2_000_000_000))

    progress = dashboard._runtime_progress(tmp_path, allow_legacy_scan=True)

    assert len(progress) == 1
    assert progress[0]["current"] == 2


def test_tw_feature_inventory_distinguishes_conditional_and_unverified_fields(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(dashboard, "build_feature_inventory", lambda _root: {
        "rows": [
            {"dataset_id": "physical:tw-public:stock-features", "field": "fallback_reason", "non_null_count": 0},
            {"dataset_id": "physical:tw-public:training-features", "field": "twpub_usdtwd_log", "non_null_count": 0},
        ],
        "datasets_with_schema": 2, "datasets_total": 2,
        "files_with_schema": 2, "files_total": 2,
        "state": "complete", "basis": "fixture",
    })
    result = build_data_monitor_feature_inventory(tmp_path, monitor_status={"sources": []})
    by_field = {row["field"]: row for row in result["rows"]}
    assert by_field["fallback_reason"]["field_role"] == "conditional"
    assert "不代表日價缺漏" in by_field["fallback_reason"]["availability_note"]
    assert "發布時間" in by_field["twpub_usdtwd_log"]["availability_note"]


def test_date_only_coverage_is_measured_through_end_of_day() -> None:
    parsed = dashboard._parse_time("2026-08-17")

    assert parsed == datetime(2026, 8, 17, 23, 59, 59, tzinfo=UTC)


def test_provisional_macro_fields_have_separate_non_pit_inventory(
    tmp_path: Path,
) -> None:
    output = tmp_path / "artifacts/data_quality/tw_public_provisional_macro/events.parquet"
    output.parent.mkdir(parents=True)
    output.write_bytes(b"fixture")
    output.with_suffix(".summary.json").write_text(json.dumps({
        "output_sha256": hashlib.sha256(b"fixture").hexdigest(),
        "total_rows": 2,
        "feature_coverage": {
            "twpub_cbc_m1b_log": {
                "rows": 2, "raw_value_only_rows": 1,
                "estimated_publication_date_rows": 1,
                "first_subject_period": "2020-01", "last_subject_period": "2020-02",
            },
        },
    }), encoding="utf-8")

    rows = dashboard._tw_public_sources(tmp_path, now=datetime(2026, 9, 17, tzinfo=UTC))
    field = next(row for row in rows if row["id"] == "tw-public:provisional-feature:twpub_cbc_m1b_log")
    stats = dashboard._record_stats_for_row(field, {})

    assert field["status"] == "degraded"
    assert field["publishable"] is False
    assert field["rows"] == 2
    assert "推定發布日 1 筆" in field["status_label"]
    assert stats["count"] == 2
    assert stats["first"] == "2020-01"
    assert stats["last"] == "2020-02"
    assert "不是實際發布時刻" in stats["basis"]
    aggregate_valid = next(row for row in rows if row["id"] == "tw-public:provisional_macro_feature_events")
    assert "1/1 欄" in aggregate_valid["status_label"]

    output.write_bytes(b"changed after receipt")
    stale_rows = dashboard._tw_public_sources(tmp_path, now=datetime(2026, 9, 17, tzinfo=UTC))
    assert not any(row["id"].startswith("tw-public:provisional-feature:") for row in stale_rows)
    aggregate = next(row for row in stale_rows if row["id"] == "tw-public:provisional_macro_feature_events")
    assert aggregate["rows"] is None
    assert "雜湊不符" in aggregate["status_label"]


def test_official_release_archives_require_their_own_active_timer() -> None:
    row = {"id": "tw-public:cbc_money_release_vintages", "parent_id": "group:tw-public",
           "status": "complete", "automation_eligible": True}
    now = datetime(2026, 9, 17, 7, 0, tzinfo=UTC)
    unrelated = {"tw_public_source_events": {"active": True},
                 "tw_public_release_archives": {"timer_active": False, "active": False}}
    pending = dashboard._automation_for_row(row, now=now, refresh_services=unrelated)
    assert pending["automatic_update"] is False
    assert pending["schedule_state"] == "not_configured"
    assert pending["service_keys"] == ["tw_public_release_archives"]
    scheduled = dashboard._automation_for_row(
        row, now=now,
        refresh_services={"tw_public_release_archives": {
            "timer_active": True, "active": False,
            "next_run_at_utc": "2026-09-17T08:30:00Z",
        }},
    )
    assert scheduled["automatic_update"] is True
    assert scheduled["schedule_state"] == "scheduled"


def test_elapsed_intraday_timer_is_not_reported_as_healthy_automation() -> None:
    row = {
        "id": "group:crypto-reference",
        "status": "waiting",
        "status_label": "等待下一輪",
        "automation_eligible": True,
    }
    automation = dashboard._automation_for_row(
        row,
        now=datetime(2026, 9, 25, 4, tzinfo=UTC),
        refresh_services={
            "registered_intraday": {
                "active": False,
                "timer_active": True,
                "timer_state": "elapsed",
                "next_run_at_utc": None,
            }
        },
    )
    assert automation["automatic_update"] is False
    assert automation["schedule_state"] == "timer_unarmed"
    assert automation["unarmed_service_keys"] == ["registered_intraday"]
    assert dashboard._operation_state(row, automation) == (
        "unable", "failed", "自動 timer 已啟用，但沒有下一次觸發"
    )


@pytest.mark.parametrize("eta_state,execution", [
    ("source_gaps", "source_quality_review"),
    ("waiting_audit", "unverified"),
    ("unknown", "failed"),
])
def test_degraded_status_preserves_native_source_and_audit_evidence(eta_state, execution):
    row = {"status": "degraded", "status_label": "來源證據", "eta": {"state": eta_state}}
    assert dashboard._operation_state(row, {"mode": "timer"}) == ("unable", execution, "來源證據")


def test_tej_registry_survives_pressure_on_both_sqlite_reads(tmp_path, monkeypatch):
    import sqlite3
    from stockagent.live import tej_dashboard

    row = {"table_id": "fixture", "smart_id": "TW1", "name": "選擇權", "category": "options",
           "phase": "P1", "frequency": "daily", "state": "running", "fields": 4, "exported_rows": 200}
    observation = {"state": "running", "tables": [row]}
    monkeypatch.setattr(tej_dashboard, "build_tej_public_status", lambda *_args, **_kw: observation)
    path = tmp_path / "tej_catalog_snapshot.json"
    now = datetime(2026, 12, 5, tzinfo=UTC)
    first = dashboard._tej_sources(tmp_path, now=now, catalog_snapshot=path)
    assert first[0]["rows"] == 200 and first[0]["status"] == "updating"
    assert "exported_rows" not in json.loads(path.read_text())["tables"][0]

    def locked(_root):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(tej_dashboard, "_read", locked)
    observation = {"state": "metadata_unavailable", "tables": []}
    retained = dashboard._tej_sources(tmp_path, now=now, catalog_snapshot=path)
    assert retained[0]["id"] == first[0]["id"] and retained[0]["registry_alias"]
    assert retained[0]["rows"] is None and retained[0]["coverage"] is None
    assert "沿用前次目錄" in retained[0]["status_label"]


def test_dune_subscription_gate_is_not_reported_as_scheduled_catch_up(
    tmp_path: Path,
) -> None:
    configs = tmp_path / "configs"
    configs.mkdir()
    (configs / "dune_crypto_queries.json").write_text(
        json.dumps(
            {
                "queries": [
                    {
                        "id": "fixture_query",
                        "enabled": True,
                        "history_start": "2026-01-01",
                        "chunk_months": 3,
                        "description": "fixture",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    output = tmp_path / "data_dune_crypto"
    output.mkdir()
    (output / "download_summary.json").write_text(
        json.dumps(
            {
                "state": "blocked",
                "blocked_credit_partitions": 0,
                "blocked_subscription_partitions": 4,
                "results": [
                    {
                        "query_id": "fixture_query",
                        "status": "not_started_subscription",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    rows = dashboard._crypto_history_sources(
        tmp_path,
        now=datetime(2026, 9, 16, tzinfo=UTC),
    )
    row = next(item for item in rows if item["id"] == "dune-query:fixture_query")

    assert row["status"] == "blocked"
    assert row["status_label"] == "Dune 訂閱不支援 API SQL 執行"
    assert row["eta"]["state"] == "external_input"


def test_tw_public_monitor_builds_only_requested_official_source_scope(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(
        dashboard,
        "_tw_public_sources",
        lambda _root, *, now: [
            {
                "id": "tw-public:fixture",
                "parent_id": "group:tw-public",
                "scope": "logical_source",
                "title": "fixture",
                "provider": "TWSE",
                "category": "daily",
                "status": "current",
                "status_label": "完整",
                "cadence": "每日",
                "latest_at_utc": now.isoformat(),
                "data_through": "2026-09-02",
                "freshness": {"state": "current", "age_seconds": 0.0},
                "coverage": {
                    "current": 1,
                    "total": 1,
                    "ratio": 1.0,
                    "unit": "資料集",
                },
                "eta": {"state": "complete", "remaining_seconds": 0},
                "rows": 1,
                "publishable": True,
                "automation_eligible": True,
                "detail": "fixture",
                "warnings": [],
            }
        ],
    )
    monkeypatch.setattr(
        dashboard,
        "_shioaji_sources",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("unrelated Shioaji rows must not be built")
        ),
    )

    payload = build_tw_public_monitor_status(
        tmp_path,
        now=datetime(2026, 9, 2, tzinfo=UTC),
        refresh_services={},
    )

    assert payload["scope"] == "tw_public_official_sources"
    assert payload["read_only"] is True
    assert payload["production_control_possible"] is False
    assert payload["summary"]["registered_items"] == 1
    assert payload["sources"][0]["id"] == "tw-public:fixture"
    json.dumps(payload, allow_nan=False)


def test_data_monitor_registers_catalog_and_marks_stale_receipt(tmp_path: Path) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "datasets": [
                    {
                        "dataset": "okx",
                        "source": "data_okx",
                        "role": "training",
                        "publish": True,
                        "note": "fixture",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    data = tmp_path / "data_okx"
    data.mkdir()
    (data / "download_summary.json").write_text(
        json.dumps(
            {
                "end_date": "2026-07-01",
                "symbol_count": 2,
                "row_count": 100,
                "status_counts": {"updated": 2},
            }
        ),
        encoding="utf-8",
    )

    stages: dict[str, float] = {}
    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, tzinfo=UTC),
        refresh_services={},
        timing_ms=stages,
    )

    assert payload["read_only"] is True
    assert payload["production_control_possible"] is False
    assert payload["tw_stock_calendar"]["today_status"] == "closed"
    assert payload["tw_stock_calendar"]["starts_at_utc"] is None
    assert "integrity_checks" in payload
    assert payload["summary"]["storage_groups"] == 1
    assert payload["groups"][0]["id"] == "group:okx"
    assert payload["groups"][0]["status"] == "stale"
    assert payload["groups"][0]["operation_state"] == "catching_up"
    assert payload["groups"][0]["coverage"]["ratio"] == 1.0
    assert payload["groups"][0]["eta"]["remaining_seconds"] is None
    assert payload["record_inventory_progress"]["identity_unbound_files"] == 0
    assert payload["record_inventory_progress"]["identity_rechecked_files"] == 0
    assert {
        "inventory_and_groups", "shioaji_status", "openbb_status",
        "service_state_and_runtime_progress", "specialize_groups",
        "finlab_sources_and_acquisition", "logical_sources",
        "enrich_and_rollup", "row_stats_and_integrity",
    } <= set(stages)
    assert all(value >= 0 for value in stages.values())
    assert "public_projection_stages_ms" not in payload
    json.dumps(payload, allow_nan=False)


def test_data_monitor_uses_fresh_progress_receipt_for_eta(tmp_path: Path) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "coinmetrics-community",
                        "source": "data_coinmetrics_community",
                        "role": "analytics",
                        "publish": False,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    data = tmp_path / "data_coinmetrics_community"
    data.mkdir()
    (data / "progress.json").write_text(
        json.dumps(
            {
                "state": "running",
                "label": "Coin Metrics Community 全量日資料",
                "current": 100,
                "total": 400,
                "unit": "asset",
                "remaining_seconds": 900,
                "estimated_complete_at_utc": "2026-08-16T05:15:00+00:00",
                "updated_at_utc": "2026-08-16T05:00:00+00:00",
                "status_counts": {"updated": 99, "failed": 1},
                "basis": "measured asset throughput",
            }
        ),
        encoding="utf-8",
    )

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, 5, 1, tzinfo=UTC),
        refresh_services={},
    )
    group = payload["groups"][0]

    assert group["status"] == "updating"
    assert group["operation_state"] == "catching_up"
    assert group["coverage"]["ratio"] == 0.25
    assert group["eta"]["remaining_seconds"] == 900
    assert group["eta"]["basis"] == "measured asset throughput"
    assert (
        "目前批次已有 1 個失敗／部分完成項；更新器仍會完成其餘工作並保留錯誤明細。"
        in group["warnings"]
    )


def test_structured_progress_receipt_beats_transient_tqdm_log(
    tmp_path: Path,
) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "bybit",
                        "source": "data_bybit",
                        "role": "training",
                        "publish": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    data = tmp_path / "data_bybit/1m"
    data.mkdir(parents=True)
    (data / "progress.json").write_text(
        json.dumps(
            {
                "state": "running",
                "phase": "candles",
                "current": 600,
                "total": 815,
                "unit": "symbol",
                "remaining_seconds": 200,
                "updated_at_utc": "2026-08-20T01:00:00Z",
            }
        ),
        encoding="utf-8",
    )
    logs = tmp_path / "artifacts/daily_downloader/registered_intraday"
    logs.mkdir(parents=True)
    (logs / "fixture.log").write_text(
        "download:bybit: 1%|#| 16/815 [00:10<08:00, 1.0it/s]\n",
        encoding="utf-8",
    )

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 20, 1, 1, tzinfo=UTC),
        refresh_services={"registered_intraday": {"active": True}},
        shioaji_status={"pipelines": []},
        openbb_status={},
    )
    group = payload["groups"][0]

    assert group["coverage"]["current"] == 600
    assert group["coverage"]["total"] == 815
    assert group["eta"]["remaining_seconds"] == 200


def test_running_legacy_page_progress_cannot_claim_false_hundred_percent(
    tmp_path: Path,
) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "binance",
                        "source": "data_binance",
                        "role": "training",
                        "publish": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    data = tmp_path / "data_binance/1m"
    data.mkdir(parents=True)
    (data / "progress.json").write_text(
        json.dumps(
            {
                "state": "running",
                "phase": "taker_buy_sell_volume",
                "current": 6_270,
                "total": 6_270,
                "unit": "request-page-or-feature-stage",
                "remaining_seconds": 0,
                "updated_at_utc": "2026-08-20T01:00:00+00:00",
                "status_counts": {"page_fetched": 400_000, "ok": 800},
            }
        ),
        encoding="utf-8",
    )

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 20, 1, 1, tzinfo=UTC),
        refresh_services={},
    )
    group = payload["groups"][0]

    assert group["status"] == "updating"
    assert group["coverage"] is None
    assert group["eta"]["state"] == "warming_up"
    assert group["eta"]["remaining_seconds"] is None
    assert any("假 100%" in warning for warning in group["warnings"])


@pytest.mark.parametrize("cycle_complete", [False, True])
def test_partial_archive_summary_cannot_be_hidden_by_complete_progress(
    tmp_path: Path, cycle_complete: bool,
) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "binance-public-archive",
                        "source": "data_binance_archive",
                        "role": "training",
                        "publish": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    archive = tmp_path / "data_binance_archive"
    archive.mkdir()
    (archive / "download_summary.json").write_text(
        json.dumps(
            {
                "state": "partial",
                "cycle_state": "complete" if cycle_complete else "failed",
                "end_date": "2026-08-19",
                "durable_object_status_counts" if cycle_complete else "status_counts": {
                    "complete": 306_378,
                    "quarantined_repair_required": 1_355,
                },
            }
        ),
        encoding="utf-8",
    )
    (archive / "progress.json").write_text(
        json.dumps(
            {
                "state": "complete",
                "current": 307_733,
                "total": 307_733,
                "updated_at_utc": "2026-08-20T00:00:00+00:00",
            }
        ),
        encoding="utf-8",
    )

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 20, 1, 0, tzinfo=UTC),
        refresh_services={},
    )
    group = payload["groups"][0]

    assert group["status"] == "degraded"
    if cycle_complete:
        assert group["status_label"] == "本輪維護完成；歷史資料仍有未驗證缺口"
        assert any("cycle_state=complete" in warning for warning in group["warnings"])
        assert group["coverage"] is None
    else:
        assert group["coverage"]["ratio"] < 1.0
        assert "失敗" in group["status_label"]


def test_sequential_service_does_not_mark_future_provider_stage_active(
    tmp_path: Path,
) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "bybit",
                        "source": "data_bybit",
                        "role": "training",
                        "publish": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, tzinfo=UTC),
        refresh_services={
            "registered_intraday": {"active": True},
            "registered_daily": {"active": False},
        },
        shioaji_status={"pipelines": []},
        openbb_status={},
    )

    assert payload["groups"][0]["status"] == "unavailable"
    assert payload["groups"][0]["operation_state"] == "unable"


def test_refresh_services_use_fresh_sanitized_snapshot(
    monkeypatch, tmp_path: Path
) -> None:
    snapshot = tmp_path / "refresh_services.json"
    snapshot.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "generated_at_utc": "2026-08-18T02:00:00+00:00",
                "services": {
                    "registered_daily": {
                        "active": False,
                        "state": "failed",
                        "result": "exit-code",
                        "timer_active": True,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(dashboard, "_systemd_property_sets", lambda *_: {})

    states = dashboard._refresh_service_states(
        snapshot_path=snapshot,
        now=datetime(2026, 8, 18, 2, 1, tzinfo=UTC),
        prefer_snapshot=True,
    )

    assert states["registered_daily"]["state"] == "failed"
    assert states["registered_daily"]["timer_active"] is True
    assert states["registered_daily"]["evidence_source"] == "systemd_snapshot"


def test_owner_probe_timeout_keeps_independent_jobs_and_never_refreshes_old_clock(tmp_path, monkeypatch):
    from stockagent.data_sync import storage_automation
    from scripts import snapshot_data_refresh_services as producer

    at = datetime(2026, 12, 11, 3, tzinfo=UTC)
    path = tmp_path/'refresh.json'
    monkeypatch.setattr(dashboard, '_REFRESH_UNITS', {
        'one': {'service': 'one.service', 'timer': 'one.timer'},
        'two': {'service': 'two.service', 'timer': 'two.timer'},
    })
    partial = b'Id=one.service\nActiveState=failed\nResult=exit-code\n\nId=two.service\nActiveState=act'
    def timeout(command, **kwargs):
        assert kwargs['timeout'] == 10
        raise storage_automation.subprocess.TimeoutExpired(command, 10, output=partial)
    monkeypatch.setattr(storage_automation.subprocess, 'run', timeout)
    rows = producer._sample_refresh_owners(path, at)
    assert rows['one']['evidence_source'] == 'systemd_live' and rows['one']['state'] == 'failed'
    assert rows['two']['evidence_source'] == 'cgroup_fallback'
    fixed = path.read_bytes()
    partial = b''
    rows = producer._sample_refresh_owners(path, at+timedelta(seconds=60))
    assert rows['one']['evidence_source'] == 'systemd_snapshot'
    assert rows['two']['evidence_source'] == 'cgroup_snapshot'
    assert rows['one']['evidence_generated_at_utc'] == at.isoformat() and path.read_bytes() == fixed
    assert producer._sample_refresh_owners(path, at+timedelta(seconds=181)) == {}
    assert path.read_bytes() == fixed


def test_data_monitor_page_is_local_read_only_and_exposes_progress() -> None:
    root = Path(__file__).resolve().parents[1] / "services/data_monitor_dashboard"
    html = (root / "index.html").read_text(encoding="utf-8")
    javascript = (root / "app.js").read_text(encoding="utf-8")
    assert "dashboard-core.css?v=6" in html
    assert 'src="../dashboard-core.js?v=20"' in html
    assert 'role="status" aria-live="polite"' in html
    assert 'class="table-scroll" tabindex="0" role="region"' in html
    assert "DETAIL_LINKS.has" in javascript
    assert 'id="overall-progress"' in html
    assert 'id="source-rows"' in html
    assert "http://" not in html and "https://" not in html
    assert 'details ? "api/details" : "api/summary"' in javascript
    assert "FULL_REFRESH_TICKS = 6" in javascript
    assert "SOURCE_PAGE_SIZE = 25" in javascript
    assert "MOBILE_SOURCE_PAGE_SIZE = 10" in javascript
    assert 'id="load-more"' in html
    assert "textContent" in javascript
    assert "remaining_seconds" in javascript
    assert "OPERATION_ORDER" in javascript
    assert "automation.next_run_at_utc" in javascript
    assert "publicationLines" in javascript
    assert "row.acquisition_progress" in javascript
    assert "發布／偵測／下次取得" in html
    assert "首筆到達就推進下一資料日" in html
    assert "min-width:1440px" not in (root / "styles.css").read_text(encoding="utf-8")
    assert "正在抓／還沒到最新" in html
    assert "正在串流" in html
    assert "已完成／已到最新" in html
    assert "無法完成" in html
    assert "已延後／未啟用" in html
    assert "設定／憑證閘門" in html
    assert "清冊參照／不重複計算" in html
    assert "styles.css?v=21" in html
    import hashlib
    for asset in ("app.js", "storage.js"):
        assert f"{asset}?v={hashlib.sha256((root / asset).read_bytes()).hexdigest()[:12]}" in html
    assert 'id="tw-calendar-state"' in html
    assert "data.tw_stock_calendar" in javascript
    assert 'id="feature-rows"' in html
    assert 'id="feature-search"' in html
    assert "inventory.identity_unbound_files" in javascript
    assert 'fetchWithTimeout(`api/features/page?' in javascript
    assert 'params.set("revision", state.featureRevision)' in javascript
    assert "data.reset_required" in javascript
    assert 'id="category-filter"' in html
    assert 'id="category-grid"' in html
    assert 'id="inventory-filter"' in html
    assert "實存最早／最新／總筆數" in html
    assert "row.record_stats?.first" in javascript
    assert "row.record_stats?.last" in javascript
    assert "row.record_stats?.count" in javascript
    assert "installDetailsActivation();" in javascript
    assert "installFeatureActivation();" in javascript
    assert 'Dashboard.observeVisibility("source-list"' in javascript
    assert 'Dashboard.observeVisibility("feature-list"' in javascript
    assert "state.detailsActivated" in javascript
    assert 'id="overall-denominator"' in html
    assert 'id="deferred-items"' in html
    assert 'id="control-items"' in html
    assert 'stateName === "complete"' in javascript
    assert "completionDate.getTime() > Date.now()" in javascript
    assert 'value == null || value === ""' in javascript


def test_operation_sort_and_endpoint_timing_reconcile(tmp_path: Path) -> None:
    registry = tmp_path / "configs/data_sync"
    registry.mkdir(parents=True)
    (registry / "packed_datasets.json").write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "legacy-parquet",
                        "source": "data_parquet",
                        "role": "legacy",
                    },
                    {
                        "dataset": "forex-pepperstone",
                        "source": "missing",
                        "role": "training",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "data_parquet").mkdir()

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, tzinfo=UTC),
        refresh_services={},
        shioaji_status={"pipelines": []},
        openbb_status={},
    )

    rows = payload["sources"]
    ranks = [row["operation_rank"] for row in rows]
    assert ranks == sorted(ranks)
    assert [row["sort_index"] for row in rows] == list(range(1, len(rows) + 1))
    assert sum(payload["endpoint_inventory"]["state_counts"].values()) == len(rows)
    assert payload["endpoint_inventory"]["timing_defined"] == len(rows)
    assert all(row["endpoint_id"] for row in rows)
    assert all(row["automation"]["schedule_label"] for row in rows)
    assert all(row["publication"]["schedule_label"] for row in rows)
    assert all("acquisition_progress" in row for row in rows)


def test_complete_projection_enriches_each_source_only_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Roll-up and final listing must share one observation of each child."""

    original = dashboard._enrich_and_sort_rows
    visits: Counter[str] = Counter()

    def counted(rows, *, now, refresh_services):
        selected = list(rows)
        visits.update(str(row.get("id") or "") for row in selected)
        return original(selected, now=now, refresh_services=refresh_services)

    monkeypatch.setattr(dashboard, "_enrich_and_sort_rows", counted)
    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, tzinfo=UTC),
        refresh_services={},
        shioaji_status={"pipelines": []},
        openbb_status={},
    )

    assert payload["sources"]
    assert payload["integrity_checks"]["checks"]["duplicate_endpoint_ids"] == 0
    assert set(visits) == {str(row["id"]) for row in payload["sources"]}
    assert set(visits.values()) == {1}


def test_reused_child_enrichment_matches_full_rebuild_order_and_fields() -> None:
    observed = datetime(2026, 8, 16, tzinfo=UTC)
    group = {
        "id": "group:fixture", "scope": "storage_group", "title": "Fixture",
        "provider": "fixture", "status": "waiting", "eta": {"state": "waiting_schedule"},
    }
    children = [
        {
            "id": f"fixture:child:{index}", "parent_id": "group:fixture",
            "scope": "source_registry", "title": f"Child {index}",
            "provider": "fixture", "status": status,
            "eta": {"state": "complete"},
            "latest_at_utc": "2026-08-16T00:00:00Z",
        }
        for index, status in enumerate(("current", "blocked"))
    ]
    physical = {
        "id": "inventory:fixture", "parent_id": "group:fixture",
        "scope": "physical_inventory", "title": "Physical",
        "provider": "fixture", "status": "legacy",
    }
    service_states: dict[str, dict] = {}

    children_for_rollup = dashboard._enrich_and_sort_rows(
        deepcopy(children), now=observed, refresh_services=service_states
    )
    dashboard._rollup_storage_groups([group], children_for_rollup)
    expected = dashboard._enrich_and_sort_rows(
        deepcopy([group, *children, physical]),
        now=observed,
        refresh_services=service_states,
    )
    reused = dashboard._enrich_and_sort_rows(
        deepcopy([group, physical]), now=observed, refresh_services=service_states
    )
    reused.extend(children_for_rollup)
    reused.sort(key=dashboard._row_sort_key)
    for index, row in enumerate(reused, start=1):
        row["sort_index"] = index

    assert reused == expected


def test_first_data_advances_next_date_without_claiming_full_completion() -> None:
    row = {
        "id": "fixture:daily",
        "parent_id": "group:yahoo-market",
        "scope": "logical_source",
        "title": "fixture daily",
        "provider": "fixture",
        "status": "updating",
        "status_label": "running",
        "cadence": "每日",
        "latest_at_utc": "2026-08-19T06:01:00Z",
        "data_through": "2026-08-19",
        "coverage": {
            "current": 1,
            "total": 10,
            "ratio": 0.1,
            "unit": "檔",
            "label": "目前批次",
        },
        "freshness": {"state": "current", "age_seconds": 60},
        "eta": {"state": "estimating", "remaining_seconds": 90},
        "automation_eligible": True,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 19, 6, 2, tzinfo=UTC),
        refresh_services={"registered_daily": {"active": True}},
    )[0]
    progress = enriched["acquisition_progress"]

    assert progress["first_data_observed"] is True
    assert progress["preparing_for_date"] == "2026-08-20"
    assert progress["ratio"] == 0.1
    assert progress["batch_complete"] is False
    assert progress["up_to_date"] is False
    assert progress["state"] == "acquiring"


def test_unknown_denominator_stays_unknown_until_completed_receipt() -> None:
    publication = {"detected_at_utc": None, "applied_at_utc": None}
    partial = dashboard._acquisition_progress(
        {"data_through": "2026-08-19", "rows": 1, "coverage": None},
        operation="catching_up",
        execution="running",
        publication=publication,
    )
    complete = dashboard._acquisition_progress(
        {
            "data_through": "2026-08-19",
            "rows": 1,
            "coverage": None,
            "latest_at_utc": "2026-08-19T06:00:00Z",
            "eta": {"state": "complete"},
        },
        operation="complete",
        execution="idle_current",
        publication=publication,
    )

    assert partial["ratio"] is None
    assert partial["up_to_date"] is False
    assert complete["ratio"] == 1.0
    assert complete["unit"] == "完成收據"
    assert complete["up_to_date"] is True


def test_tw_publication_receipt_keeps_probe_boundary_and_detection_separate(
    tmp_path: Path,
) -> None:
    receipt = tmp_path / "artifacts/data_refresh/tw_public/publications/close"
    receipt.mkdir(parents=True)
    (receipt / "latest.json").write_text(
        json.dumps(
            {
                "phase": "close",
                "scheduled_boundary": "14:00:00",
                "official_basis": "fixture product boundary",
                "started_at_taipei": "2026-08-19T14:00:01+08:00",
                "completed_at_taipei": "2026-08-19T14:00:03+08:00",
                "status": "ok",
                "selected_datasets": ["fixture"],
                "changed_datasets": [{"dataset": "fixture"}],
            }
        ),
        encoding="utf-8",
    )

    index = dashboard._tw_public_publication_index(tmp_path)

    assert index["fixture"][0]["scheduled_boundary"] == "14:00:00"
    assert index["fixture"][0]["content_change_observed"] is True
    assert index["fixture"][0]["last_completed_at_utc"] == "2026-08-19T06:00:03Z"


def test_tw_public_source_rollup_accepts_only_verified_official_fallback(
    tmp_path: Path,
) -> None:
    data = tmp_path / "data_tw_public"
    events = tmp_path / "artifacts/data_refresh/tw_public/events"
    data.mkdir(parents=True)
    events.mkdir(parents=True)
    (data / "dataset_manifest.json").write_text(
        json.dumps(
            [
                {
                    "name": "tdcc_shareholding_distribution",
                    "source": "TDCC OpenAPI",
                    "tags": ["tdcc", "ownership"],
                },
                {
                    "name": "data_gov_tdcc_shareholding_distribution",
                    "source": "data.gov.tw",
                    "tags": ["tdcc", "ownership"],
                },
            ]
        ),
        encoding="utf-8",
    )
    (data / "download_summary.json").write_text(
        json.dumps({"end_date": "2026-08-24", "coverage_complete": True}),
        encoding="utf-8",
    )
    (data / "download_report.csv").write_text(
        "dataset,status,rows,failed_dates,missing_dates_after,coverage_complete\n"
        "tdcc_shareholding_distribution,up_to_date,136629,0,0,\n"
        "data_gov_tdcc_shareholding_distribution,ok,68578,0,0,\n",
        encoding="utf-8",
    )
    (events / "latest.json").write_text(
        json.dumps(
            {
                "status": "ok",
                "accepted_source_fallbacks": {
                    "tdcc_shareholding_distribution": (
                        "data_gov_tdcc_shareholding_distribution"
                    )
                },
                "datasets": {
                    "tdcc_shareholding_distribution": {
                        "last_probe_status": "failed",
                        "last_checked_at_taipei": "2026-08-25T09:00:00+08:00",
                    },
                    "data_gov_tdcc_shareholding_distribution": {
                        "last_probe_status": "ok",
                        "observed_version": "v2",
                        "applied_version": "v2",
                        "last_download_status": "ok",
                        "last_checked_at_taipei": "2026-08-25T09:00:00+08:00",
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    rows = dashboard._tw_public_sources(
        tmp_path,
        now=datetime(2026, 8, 25, 1, 5, tzinfo=UTC),
    )
    enriched = dashboard._enrich_and_sort_rows(
        rows,
        now=datetime(2026, 8, 25, 1, 5, tzinfo=UTC),
        refresh_services={},
    )
    direct = next(
        row
        for row in enriched
        if row["title"] == "tdcc_shareholding_distribution"
    )

    assert direct["operation_state"] == "complete"
    assert direct["is_latest"] is True
    assert direct["source_fallback"]["accepted"] is True
    assert direct["source_fallback"]["replacement_dataset"] == (
        "data_gov_tdcc_shareholding_distribution"
    )
    assert any("原端點探測失敗" in warning for warning in direct["warnings"])


def test_dgbas_release_archive_monitor_keeps_progress_and_completion_distinct(
    tmp_path: Path,
) -> None:
    data = tmp_path / "data_tw_public"
    state = data / "state"
    state.mkdir(parents=True)
    (data / "dataset_manifest.json").write_text("[]", encoding="utf-8")
    (state / "dgbas_release_vintages.json").write_text(
        json.dumps({
            "status": "running", "phase": "downloading",
            "started_at_utc": "2026-09-16T00:00:00+00:00",
            "completed_releases": 30, "total_releases": 100,
            "estimated_seconds_remaining": 70,
        }), encoding="utf-8",
    )
    now = datetime(2026, 9, 16, 1, 0, tzinfo=UTC)
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:dgbas_release_vintages")
    assert row["status"] == "updating"
    assert row["coverage"]["ratio"] == 0.3
    assert row["eta"]["remaining_seconds"] == 70
    (state / "dgbas_release_vintages.json").write_text(
        json.dumps({"status": "complete", "complete": True,
                    "registered_releases": 100, "saved_releases": 100}),
        encoding="utf-8",
    )
    # A completion flag without the durable parquet is not a completed source.
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:dgbas_release_vintages")
    assert row["status"] == "degraded"
    (state / "dgbas_release_vintages.json").write_text(
        json.dumps({"status": "degraded", "complete": False,
                    "source_access_blocked_reason": "Cloudflare HTTP 429 without Retry-After"}),
        encoding="utf-8",
    )
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:dgbas_release_vintages")
    assert row["eta"]["state"] == "waiting_source_access"
    assert "429" in " ".join(row["warnings"])


def test_cbc_release_archive_monitor_requires_durable_receipt(tmp_path: Path) -> None:
    data = tmp_path / "data_tw_public"
    state = data / "state"
    state.mkdir(parents=True)
    (data / "dataset_manifest.json").write_text("[]", encoding="utf-8")
    (state / "cbc_fx_reserve_release_vintages.json").write_text(
        json.dumps({"status": "running", "completed_releases": 20,
                    "total_releases": 40, "estimated_seconds_remaining": 80}),
        encoding="utf-8",
    )
    now = datetime(2026, 9, 16, 1, 0, tzinfo=UTC)
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:cbc_fx_reserve_release_vintages")
    assert row["status"] == "updating"
    assert row["coverage"]["ratio"] == 0.5
    assert row["eta"]["remaining_seconds"] == 80
    (state / "cbc_fx_reserve_release_vintages.json").write_text(
        json.dumps({"status": "complete", "complete": True,
                    "registered_releases": 40, "saved_releases": 40}), encoding="utf-8",
    )
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:cbc_fx_reserve_release_vintages")
    assert row["status"] == "degraded"
    (state / "cbc_fx_reserve_release_vintages.json").write_text(
        json.dumps({"status": "running", "phase": "discovering",
                    "completed_pages": 20, "total_pages": 40,
                    "estimated_seconds_remaining": 30}), encoding="utf-8",
    )
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:cbc_fx_reserve_release_vintages")
    assert row["coverage"]["ratio"] == 0.5
    assert "20/40 頁" in row["status_label"]


def test_cbc_money_release_archive_is_independent_monitor_row(tmp_path: Path) -> None:
    data = tmp_path / "data_tw_public"
    state = data / "state"
    state.mkdir(parents=True)
    (data / "dataset_manifest.json").write_text("[]", encoding="utf-8")
    (state / "cbc_money_release_vintages.json").write_text(
        json.dumps({"status": "running", "phase": "discovering",
                    "completed_pages": 5, "total_pages": 20,
                    "estimated_seconds_remaining": 30}), encoding="utf-8",
    )
    now = datetime(2026, 9, 16, 1, 0, tzinfo=UTC)
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:cbc_money_release_vintages")
    assert row["status"] == "updating"
    assert row["coverage"]["ratio"] == 0.25
    assert row["eta"]["remaining_seconds"] == 30
    assert row["publishable"] is False

    (data / "cbc_money_release_vintages.parquet").write_bytes(b"saved archive")
    (state / "cbc_money_release_vintages.json").write_text(
        json.dumps({"status": "complete", "complete": True,
                    "value_history_complete": False, "registered_releases": 12,
                    "saved_releases": 12, "missing_periods": ["2000-06"]}),
        encoding="utf-8",
    )
    row = next(item for item in dashboard._tw_public_sources(tmp_path, now=now)
               if item["id"] == "tw-public:cbc_money_release_vintages")
    assert row["status"] == "degraded"
    assert row["publishable"] is False
    assert "1 個月" in row["warnings"][-1]


def test_streaming_requires_open_window_and_recent_endpoint_heartbeat() -> None:
    base = {
        "id": "shioaji:fop_stream",
        "parent_id": "group:tw-microstructure-captures-cold",
        "scope": "logical_source",
        "title": "fixture stream",
        "provider": "Shioaji",
        "category": "realtime",
        "status": "updating",
        "status_label": "active",
        "latest_at_utc": "2026-08-17T01:04:30Z",
        "freshness": {"state": "continuous", "age_seconds": 30},
        "eta": {"state": "continuous", "remaining_seconds": None},
        "automation_eligible": True,
    }
    service = {"shioaji_fop_stream": {"active": True}}
    open_rows = dashboard._enrich_and_sort_rows(
        [base],
        now=datetime(2026, 8, 17, 1, 5, tzinfo=UTC),
        refresh_services=service,
    )
    closed_rows = dashboard._enrich_and_sort_rows(
        [base],
        now=datetime(2026, 8, 16, 1, 5, tzinfo=UTC),
        refresh_services=service,
    )

    assert open_rows[0]["operation_state"] == "streaming"
    assert open_rows[0]["execution_state"] == "streaming"
    assert closed_rows[0]["operation_state"] == "catching_up"
    assert closed_rows[0]["execution_state"] == "waiting_stream_window"


def test_shared_active_service_does_not_mark_completed_endpoint_running() -> None:
    row = {
        "id": "free-source:bybit_public_derivatives",
        "parent_id": "group:bybit",
        "scope": "source_registry",
        "title": "Bybit",
        "provider": "Bybit",
        "status": "current",
        "status_label": "current",
        "freshness": {"state": "current", "age_seconds": 60},
        "eta": {"state": "complete", "remaining_seconds": 0},
        "automation_eligible": True,
    }
    rows = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 16, tzinfo=UTC),
        refresh_services={"registered_intraday": {"active": True}},
    )

    assert rows[0]["automation"]["service_active"] is True
    assert rows[0]["automation"]["job_running"] is False
    assert rows[0]["operation_state"] == "complete"


def test_data_monitor_reuses_prebuilt_dependency_snapshots(
    tmp_path: Path, monkeypatch
) -> None:
    registry = tmp_path / "configs/data_sync/packed_datasets.json"
    registry.parent.mkdir(parents=True)
    registry.write_text(json.dumps({"datasets": []}), encoding="utf-8")
    monkeypatch.setattr(
        dashboard,
        "build_shioaji_public_status",
        lambda _root: (_ for _ in ()).throw(AssertionError("duplicate Shioaji read")),
    )
    monkeypatch.setattr(
        dashboard,
        "build_openbb_public_status",
        lambda _root: (_ for _ in ()).throw(AssertionError("duplicate OpenBB read")),
    )
    payload = dashboard.build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, tzinfo=UTC),
        refresh_services={},
        shioaji_status={"pipelines": []},
        openbb_status={},
    )
    assert payload["read_only"] is True


def test_data_monitor_preserves_shioaji_partial_freshness_evidence(
    tmp_path: Path,
) -> None:
    registry = tmp_path / "configs/data_sync/packed_datasets.json"
    registry.parent.mkdir(parents=True)
    registry.write_text(json.dumps({"datasets": []}), encoding="utf-8")
    payload = dashboard.build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 22, 20, 0, tzinfo=UTC),
        refresh_services={},
        shioaji_status={
            "pipelines": [
                {
                    "id": "minute_research",
                    "title": "股票分鐘因果研究資料",
                    "status": "partial",
                    "status_label": "既有研究資料可用；等待最新來源",
                    "data_through": "2026-08-20",
                    "coverage": {"current": 2621, "total": 2747},
                    "eta": {"state": "waiting_upstream"},
                    "warnings": ["目標為 2026-08-21。"],
                }
            ]
        },
        openbb_status={},
    )
    row = next(
        item for item in payload["sources"] if item["id"] == "shioaji:minute_research"
    )
    assert row["status"] == "degraded"
    assert row["data_through"] == "2026-08-20"
    assert row["eta"]["state"] == "waiting_upstream"


def test_data_monitor_preserves_completed_shioaji_history_receipt(
    tmp_path: Path,
) -> None:
    registry = tmp_path / "configs/data_sync/packed_datasets.json"
    registry.parent.mkdir(parents=True)
    registry.write_text(
        json.dumps(
            {
                "datasets": [
                    {
                        "dataset": "tw-shioaji-history",
                        "source": "data_tw_shioaji_history",
                        "role": "training",
                        "publish": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    payload = dashboard.build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 9, 1, 14, 18, tzinfo=UTC),
        refresh_services={
            "shioaji_historical_market_data": {"active": False, "state": "dead"}
        },
        shioaji_status={
            "pipelines": [
                {
                    "id": "historical_market_data",
                    "title": "週選／月選／實際月份期貨／指數歷史",
                    "category": "historical",
                    "status": "complete",
                    "status_label": "Receipt 全部完成",
                    "latest_at_utc": "2026-09-01T14:17:23Z",
                    "coverage": {"current": 85284, "total": 85284, "ratio": 1.0},
                    "eta": {"state": "complete", "remaining_seconds": 0},
                }
            ]
        },
        openbb_status={},
    )

    source = next(
        row
        for row in payload["sources"]
        if row["id"] == "shioaji:historical_market_data"
    )
    group = next(
        row for row in payload["groups"] if row["id"] == "group:tw-shioaji-history"
    )
    assert source["parent_id"] == "group:tw-shioaji-history"
    assert source["status"] == "complete"
    assert source["operation_state"] == "complete"
    assert group["status"] == "complete"
    assert group["operation_state"] == "complete"


def test_data_monitor_registers_openbb_l1_compaction_progress(tmp_path: Path) -> None:
    now = datetime(2026, 8, 18, 2, 0, tzinfo=UTC)
    registry = tmp_path / "configs/data_sync/packed_datasets.json"
    registry.parent.mkdir(parents=True)
    registry.write_text(json.dumps({"datasets": []}), encoding="utf-8")
    payload = dashboard.build_data_monitor_public_status(
        tmp_path,
        now=now,
        refresh_services={},
        shioaji_status={"pipelines": []},
        openbb_status={
            "providers": [],
            "l1_compaction": {
                "generated_at_utc": (now - timedelta(minutes=5)).isoformat(),
                "source_age_seconds": 300,
                "success_files": 50_000,
                "compacted_files": 10_000,
                "compacted_rows": 123_456,
                "pending_files": 40_000,
                "active_segments": 5,
                "source_bytes": 1_000_000,
                "output_bytes": 250_000,
                "l0_deleted": False,
            },
        },
    )
    row = next(
        item for item in payload["sources"] if item["id"] == "openbb:l1-compaction"
    )
    assert row["status"] == "waiting"
    assert row["coverage"]["current"] == 10_000
    assert row["coverage"]["total"] == 50_000
    assert row["eta"]["remaining_seconds"] == 8_640
    assert "32,768 shard" in row["eta"]["basis"]
    assert f"{dashboard.OPENBB_L1_TIMER_INTERVAL_SECONDS // 60} 分鐘輪間隔" in row["eta"]["basis"]
    assert "交易窗口延後" in row["eta"]["basis"]
    assert "小於 32 檔" in row["eta"]["basis"]
    assert "75.00%" in row["detail"]

    service = (
        Path(__file__).resolve().parents[1]
        / "deploy/systemd/stockagent-openbb-l1-compaction.service.in"
    ).read_text(encoding="utf-8")
    assert (
        f"--max-source-files {dashboard.OPENBB_L1_MAX_SOURCE_FILES_PER_RUN}" in service
    )
    assert (
        f"--min-files-per-segment {dashboard.OPENBB_L1_MIN_FILES_PER_SEGMENT}"
        in service
    )
    assert "TimeoutStartSec=40min" in service
    timer = (
        Path(__file__).resolve().parents[1]
        / "deploy/systemd/stockagent-openbb-l1-compaction.timer.in"
    ).read_text(encoding="utf-8")
    assert "OnUnitInactiveSec=30min" in timer
    assert "RandomizedDelaySec=2min" in timer


def test_openbb_l1_eta_uses_real_schedule_and_separates_runtime_states() -> None:
    now = datetime(2026, 8, 18, 2, 0, tzinfo=UTC)
    status = {
        "providers": [],
        "l1_compaction": {
            "generated_at_utc": (now - timedelta(minutes=5)).isoformat(),
            "source_age_seconds": 300,
            "success_files": 50_000,
            "compacted_files": 10_000,
            "pending_files": 40_000,
        },
    }
    runtime = {
        "active": False,
        "timer_active": True,
        "result": "success",
        "next_run_at_utc": (now + timedelta(minutes=25)).isoformat(),
        "started_at_utc": (now - timedelta(minutes=8)).isoformat(),
        "completed_at_utc": (now - timedelta(minutes=5)).isoformat(),
    }

    def row(service: dict[str, object]) -> dict[str, object]:
        return next(
            item for item in dashboard._openbb_sources(
                status, now=now, l1_service=service
            ) if item["id"] == "openbb:l1-compaction"
        )

    scheduled = row(runtime)
    assert scheduled["status"] == "waiting"
    assert scheduled["eta"]["remaining_seconds"] == 3_780
    assert "上一輪實測 180 秒" in scheduled["eta"]["basis"]

    running = row({**runtime, "active": True})
    assert running["status"] == "active"
    assert running["eta"]["state"] == "in_progress"

    disabled = row({**runtime, "timer_active": False})
    assert disabled["status"] == "deferred"
    assert disabled["eta"]["state"] == "timer_inactive"
    assert disabled["automation_eligible"] is False


def test_data_monitor_does_not_report_complete_when_query_view_is_deferred(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 8, 18, 2, 0, tzinfo=UTC)
    registry = tmp_path / "configs/data_sync/packed_datasets.json"
    registry.parent.mkdir(parents=True)
    registry.write_text(json.dumps({"datasets": []}), encoding="utf-8")
    payload = dashboard.build_data_monitor_public_status(
        tmp_path,
        now=now,
        refresh_services={},
        shioaji_status={"pipelines": []},
        openbb_status={
            "providers": [],
            "l1_compaction": {
                "generated_at_utc": now.isoformat(),
                "source_age_seconds": 0,
                "success_files": 10,
                "compacted_files": 10,
                "pending_files": 0,
                "source_bytes": 100,
                "output_bytes": 50,
                "deferred_query_views": {
                    "economy.fred_series": "long_form_normalization_required"
                },
            },
        },
    )
    row = next(
        item for item in payload["sources"] if item["id"] == "openbb:l1-compaction"
    )
    assert row["status"] == "partial"
    assert row["eta"]["state"] == "query_normalization_required"
    assert "economy.fred_series" in " ".join(row["warnings"])


def test_free_public_registry_maps_one_source_to_multiple_datasets(
    tmp_path: Path,
) -> None:
    config = tmp_path / "configs"
    config.mkdir()
    (config / "free_public_data_sources.json").write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "bitcoin_network",
                        "provider": "fixture",
                        "implementation_status": "implemented",
                        "dataset_ids": ["fees", "hashrate"],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    data = tmp_path / "data_free_public"
    data.mkdir()
    (data / "download_manifest.json").write_text(
        json.dumps(
            {
                "results": [
                    {
                        "dataset": "fees",
                        "status": "updated",
                        "observations_added": 5,
                        "observed_at_utc": "2026-08-16T05:00:00+00:00",
                    },
                    {
                        "dataset": "hashrate",
                        "status": "updated",
                        "observations_added": 10,
                        "observed_at_utc": "2026-08-16T05:00:00+00:00",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    rows = dashboard._free_public_registry_sources(
        tmp_path, now=datetime(2026, 8, 16, 5, 1, tzinfo=UTC)
    )

    assert rows[0]["status"] == "current"
    assert rows[0]["coverage"]["current"] == 2
    assert rows[0]["coverage"]["total"] == 2
    assert rows[0]["rows"] == 15


def test_free_public_registry_can_use_specialized_summary(tmp_path: Path) -> None:
    config = tmp_path / "configs"
    config.mkdir()
    (config / "free_public_data_sources.json").write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "history",
                        "provider": "fixture",
                        "implementation_status": "implemented",
                        "summary_path": "data_history/download_summary.json",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    data = tmp_path / "data_history"
    data.mkdir()
    (data / "download_summary.json").write_text(
        json.dumps(
            {
                "row_count": 123,
                "status_counts": {"updated": 5},
                "ended_at_utc": "2026-08-16T05:00:00+00:00",
            }
        ),
        encoding="utf-8",
    )

    rows = dashboard._free_public_registry_sources(
        tmp_path, now=datetime(2026, 8, 16, 5, 1, tzinfo=UTC)
    )

    assert rows[0]["status"] == "current"
    assert rows[0]["rows"] == 123


def test_free_public_registry_explicit_alias_delegates_to_dedicated_group(
    tmp_path: Path,
) -> None:
    config = tmp_path / "configs"
    config.mkdir()
    (config / "free_public_data_sources.json").write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "dedicated_history",
                        "provider": "fixture",
                        "dataset_group": "taifex-public-history",
                        "implementation_status": "implemented",
                        "registry_alias": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    rows = dashboard._free_public_registry_sources(
        tmp_path, now=datetime(2026, 8, 16, 5, 1, tzinfo=UTC)
    )

    assert rows[0]["registry_alias"] is True
    assert rows[0]["status"] == "current"
    assert rows[0]["automation_eligible"] is False
    assert rows[0]["parent_id"] == "group:taifex-public-history"


def test_taifex_public_group_rows_sum_distinct_manifest_layers() -> None:
    payloads = [
        {
            "dataset": "taifex_public_history",
            "datasets": [{"rows": 10}, {"rows": 20}],
        },
        {
            "dataset": "taifex_openapi_point_in_time_catalog",
            "datasets": [{"rows": 30}, {"rows": 40}],
        },
        {"dataset": "taifex_vix_daily_recent", "rows": 5},
        {"state": "complete", "datasets": [{"rows": 10}, {"rows": 20}]},
    ]

    assert dashboard._extract_group_rows("taifex-public-history", payloads) == 105


def test_product_granularity_and_credential_contracts_are_public_but_secret_free(
    tmp_path: Path,
) -> None:
    config = tmp_path / "configs"
    (config / "data_sync").mkdir(parents=True)
    (config / "data_sync/packed_datasets.json").write_text(
        json.dumps({"datasets": []}), encoding="utf-8"
    )
    (config / "data_product_granularities.json").write_text(
        json.dumps(
            {
                "products": [
                    {
                        "id": "fixture_product",
                        "title": "Fixture",
                        "provider": "Fixture Provider",
                        "granularities": [
                            {
                                "granularity": grain,
                                "implementation": (
                                    "deferred_by_user_1m_only"
                                    if grain == "tick"
                                    else "registered_capacity_gate"
                                ),
                                "availability": "fixture",
                                "acquisition_enabled": grain != "tick",
                            }
                            for grain in ("daily", "1m", "tick")
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    receipt = tmp_path / "artifacts/data_credentials"
    receipt.mkdir(parents=True)
    (receipt / "status.json").write_text(
        json.dumps(
            {
                "generated_at_utc": "2026-08-16T05:00:00+00:00",
                "secret_values_included": False,
                "providers": [
                    {
                        "id": "fixture",
                        "provider": "Fixture Provider",
                        "state": "configured",
                        "configured_count": 1,
                        "required_count": 1,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    payload = build_data_monitor_public_status(
        tmp_path,
        now=datetime(2026, 8, 16, 5, 1, tzinfo=UTC),
        refresh_services={},
        shioaji_status={"pipelines": []},
        openbb_status={},
    )

    assert payload["summary"]["product_granularities"] == 3
    assert payload["summary"]["credential_gates"] == 1
    product_rows = [
        row for row in payload["sources"] if row["scope"] == "product_granularity"
    ]
    assert {row["granularity"] for row in product_rows} == {"daily", "1m", "tick"}
    deferred_tick = next(row for row in product_rows if row["granularity"] == "tick")
    assert deferred_tick["status"] == "deferred"
    assert deferred_tick["operation_state"] == "deferred"
    assert deferred_tick["execution_state"] == "deferred"
    assert deferred_tick["in_active_scope"] is False
    assert deferred_tick["is_latest"] is False
    assert deferred_tick["coverage"] is None
    assert deferred_tick["acquisition_progress"]["ratio"] is None
    assert deferred_tick["eta"]["state"] == "deferred"
    assert payload["summary"]["deferred"] == 1
    assert payload["endpoint_inventory"]["active_scope_total"] == sum(
        row["scope"] != "storage_group"
        and row["operation_state"] not in {"deferred", "control", "reference"}
        for row in payload["sources"]
    )
    credential = next(
        row for row in payload["sources"] if row["scope"] == "credential_gate"
    )
    assert credential["operation_state"] == "control"
    assert credential["in_active_scope"] is False
    assert credential["acquisition_progress"]["ratio"] is None
    assert payload["summary"]["control_items"] == 1
    assert payload["summary"]["credential_ready"] == 1
    serialized = json.dumps(payload, ensure_ascii=False)
    assert "API key、secret、token 值永不進入公開 payload" in serialized


def test_running_saturated_progress_and_expired_eta_are_not_published() -> None:
    row = {
        "id": "fixture:phase-transition",
        "parent_id": "group:yahoo-market",
        "scope": "logical_source",
        "title": "phase transition",
        "provider": "fixture",
        "status": "updating",
        "status_label": "still running",
        "latest_at_utc": "2026-08-20T01:00:00Z",
        "coverage": {
            "current": 10,
            "total": 10,
            "ratio": 1.0,
            "unit": "階段",
            "label": "目前階段",
        },
        "freshness": {"state": "current", "age_seconds": 60},
        "eta": {
            "state": "estimating",
            "remaining_seconds": 90,
            "estimated_complete_at_utc": "2026-08-20T01:00:30Z",
        },
        "automation_eligible": True,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 20, 1, 2, tzinfo=UTC),
        refresh_services={"registered_daily": {"active": True}},
    )[0]

    assert enriched["operation_state"] == "catching_up"
    assert enriched["execution_state"] == "running"
    assert enriched["eta"]["state"] == "warming_up"
    assert enriched["eta"]["remaining_seconds"] is None
    assert enriched["eta"]["estimated_complete_at_utc"] is None
    assert enriched["acquisition_progress"]["ratio"] is None
    assert any("ETA 已過期" in warning for warning in enriched["warnings"])


def test_stale_complete_receipt_waits_for_publication_evidence() -> None:
    row = {
        "id": "fixture:stale-complete",
        "parent_id": "group:fixture",
        "scope": "logical_source",
        "title": "stale complete",
        "provider": "fixture",
        "status": "complete",
        "status_label": "old batch complete",
        "latest_at_utc": "2026-08-01T00:00:00Z",
        "coverage": dashboard._coverage(10, 10, unit="資料集", label="舊收據"),
        "freshness": {"state": "stale", "age_seconds": 1_000_000},
        "eta": dashboard._complete_eta(),
        "automation_eligible": True,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 20, tzinfo=UTC),
        refresh_services={},
    )[0]

    assert enriched["operation_state"] == "waiting_publication"
    assert enriched["is_latest"] is False
    assert enriched["eta"]["state"] == "waiting_publication"
    assert enriched["acquisition_progress"]["state"] == "waiting_publication"
    assert enriched["publication"]["expectation"]["state"] == "unknown"


def test_observed_new_publication_becomes_catch_up_only_after_change() -> None:
    row = {
        "id": "fixture:release", "scope": "logical_source", "provider": "fixture",
        "status": "complete", "latest_at_utc": "2026-08-01T00:00:00Z",
        "freshness": {"state": "stale"}, "eta": dashboard._complete_eta(),
        "coverage": dashboard._coverage(1, 1, unit="批", label="舊批次"),
        "_publication_hint": {
            "schedule_kind": "source_version",
            "detected_at_utc": "2026-08-02T00:00:00Z",
            "applied_at_utc": "2026-08-01T00:00:00Z",
        },
    }
    result = dashboard._enrich_and_sort_rows(
        [row], now=datetime(2026, 8, 3, tzinfo=UTC), refresh_services={},
    )[0]
    assert result["operation_state"] == "catching_up"
    assert result["publication"]["expectation"]["state"] == "due_observed"


def test_scheduled_release_only_due_after_boundary() -> None:
    row = {
        "id": "fixture:release", "scope": "logical_source", "provider": "fixture",
        "status": "complete", "latest_at_utc": "2026-08-01T00:00:00Z",
        "freshness": {"state": "stale"}, "eta": dashboard._complete_eta(),
        "_publication_hint": {
            "schedule_kind": "historical_inference",
            "expected_release_at_utc": "2026-08-03T06:00:00Z",
            "expected_release_basis": "歷史發布規律",
        },
    }
    early = dashboard._enrich_and_sort_rows(
        [row], now=datetime(2026, 8, 3, 5, tzinfo=UTC), refresh_services={},
    )[0]
    late = dashboard._enrich_and_sort_rows(
        [row], now=datetime(2026, 8, 3, 7, tzinfo=UTC), refresh_services={},
    )[0]
    assert early["operation_state"] == "waiting_publication"
    assert early["publication"]["expectation"]["state"] == "not_due"
    assert late["operation_state"] == "catching_up"
    assert late["publication"]["expectation"]["state"] == "due_inferred"
    # A recently checked receipt may still be obsolete the instant a new
    # source release crosses its known boundary; age alone cannot override it.
    fresh_receipt = {**row, "freshness": {"state": "current"}}
    just_released = dashboard._enrich_and_sort_rows(
        [fresh_receipt], now=datetime(2026, 8, 3, 7, tzinfo=UTC),
        refresh_services={},
    )[0]
    assert just_released["operation_state"] == "catching_up"


def test_incomplete_coverage_cannot_be_overridden_by_current_status() -> None:
    row = {
        "id": "fixture:incomplete-current",
        "parent_id": "group:fixture",
        "scope": "logical_source",
        "title": "incomplete current",
        "provider": "fixture",
        "status": "current",
        "status_label": "reported current",
        "coverage": dashboard._coverage(9, 10, unit="任務", label="完整稽核"),
        "freshness": {"state": "current", "age_seconds": 60},
        "eta": dashboard._complete_eta(),
        "automation_eligible": True,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 20, tzinfo=UTC),
        refresh_services={},
    )[0]

    assert enriched["operation_state"] == "catching_up"
    assert enriched["acquisition_progress"]["ratio"] == 0.9
    assert enriched["eta"]["state"] == "waiting_schedule"


def test_historical_gap_remains_catching_up_before_next_release() -> None:
    row = {
        "id": "fixture:history-gap", "scope": "logical_source", "provider": "fixture",
        "status": "complete", "latest_at_utc": "2026-08-01T00:00:00Z",
        "coverage": dashboard._coverage(9, 10, unit="分區", label="歷史分區"),
        "freshness": {"state": "stale"}, "eta": dashboard._complete_eta(),
        "automation_eligible": True,
        "_publication_hint": {
            "expected_release_at_utc": "2026-08-25T06:00:00Z",
            "expected_release_basis": "歷史規律",
        },
    }
    result = dashboard._enrich_and_sort_rows(
        [row], now=datetime(2026, 8, 20, tzinfo=UTC), refresh_services={},
    )[0]
    assert result["publication"]["expectation"]["state"] == "not_due"
    assert result["operation_state"] == "catching_up"
    assert result["acquisition_progress"]["ratio"] == 0.9


def test_blocked_endpoint_keeps_full_receipt_as_evidence_not_progress() -> None:
    row = {
        "id": "fixture:blocked-full-receipt",
        "parent_id": "group:fixture",
        "scope": "logical_source",
        "title": "blocked full receipt",
        "provider": "fixture",
        "status": "blocked",
        "status_label": "upstream unavailable",
        "coverage": dashboard._coverage(4, 4, unit="端點", label="舊批次"),
        "freshness": {"state": "stale", "age_seconds": 1_000_000},
        "eta": dashboard._complete_eta(),
        "automation_eligible": True,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 20, tzinfo=UTC),
        refresh_services={},
    )[0]

    assert enriched["operation_state"] == "unable"
    assert enriched["eta"]["state"] == "blocked"
    assert enriched["acquisition_progress"]["ratio"] is None
    assert enriched["acquisition_progress"]["state"] == "blocked"
    assert enriched["acquisition_progress"]["evidence_coverage"]["ratio"] == 1.0


def test_registry_alias_is_reference_and_excluded_from_denominator() -> None:
    row = {
        "id": "fixture:registry-alias",
        "parent_id": "group:fixture",
        "scope": "source_registry",
        "title": "registry alias",
        "provider": "fixture",
        "status": "current",
        "status_label": "owned elsewhere",
        "freshness": {"state": "unknown", "age_seconds": None},
        "coverage": None,
        "eta": dashboard._not_applicable_eta("reference", "owned elsewhere"),
        "registry_alias": True,
        "automation_eligible": False,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 20, tzinfo=UTC),
        refresh_services={},
    )[0]

    assert enriched["operation_state"] == "reference"
    assert enriched["execution_state"] == "registry_alias"
    assert enriched["in_active_scope"] is False
    assert enriched["eta"]["state"] == "reference"
    assert enriched["acquisition_progress"]["state"] == "reference"
    assert enriched["acquisition_progress"]["ratio"] is None


@pytest.mark.parametrize(
    ("implementation", "credential_state", "expected_operation", "expected_execution"),
    [
        ("not_available", "not_required", "reference", "not_applicable"),
        ("registered_credential_gate", "missing", "deferred", "waiting_credential"),
        ("implemented_credential_gate", "unknown", "deferred", "waiting_credential"),
        ("registered_source_contract_pending", "not_required", "unable", "not_configured"),
    ],
)
def test_product_capability_boundaries_do_not_create_false_active_failures(
    implementation: str,
    credential_state: str,
    expected_operation: str,
    expected_execution: str,
) -> None:
    row = {
        "id": "product:fixture:tick",
        "parent_id": "group:fixture",
        "scope": "product_granularity",
        "title": "fixture tick",
        "provider": "fixture",
        "status": "unavailable" if expected_operation != "unable" else "waiting",
        "status_label": "explicit capability boundary",
        "freshness": {"state": "unknown", "age_seconds": None},
        "coverage": None,
        "eta": dashboard._unknown_eta("blocked", "fixture"),
        "implementation": implementation,
        "credential_state": credential_state,
        "automation_eligible": False,
    }

    enriched = dashboard._enrich_and_sort_rows(
        [row],
        now=datetime(2026, 8, 20, tzinfo=UTC),
        refresh_services={},
    )[0]

    assert enriched["operation_state"] == expected_operation
    assert enriched["execution_state"] == expected_execution
    assert enriched["in_active_scope"] is (expected_operation == "unable")
    assert enriched["acquisition_progress"]["ratio"] is None


def test_monitor_integrity_checks_recompute_final_public_dto_contracts() -> None:
    group = {
        "id": "group:fixture",
        "scope": "storage_group",
        "operation_state": "complete",
        "in_active_scope": True,
        "freshness": {"state": "current"},
        "eta": {"state": "complete"},
        "coverage": {"ratio": 1.0},
        "acquisition_progress": {"ratio": 1.0},
    }
    endpoint = {
        "id": "fixture:endpoint",
        "parent_id": "group:fixture",
        "scope": "logical_source",
        "operation_state": "complete",
        "in_active_scope": True,
        "freshness": {"state": "current"},
        "eta": {"state": "complete"},
        "coverage": {"ratio": 1.0},
        "acquisition_progress": {"ratio": 1.0},
    }

    passed = dashboard._monitor_integrity_checks(
        [group, endpoint], active_data_endpoints=1
    )
    failed = dashboard._monitor_integrity_checks(
        [group, {**endpoint, "freshness": {"state": "stale"}}],
        active_data_endpoints=1,
    )

    assert passed["state"] == "pass"
    assert passed["violations"] == 0
    assert failed["state"] == "fail"
    assert failed["checks"]["complete_with_stale_freshness"] == 1


def test_on_demand_snapshot_is_not_a_freshness_or_completion_certificate():
    from stockagent.live import data_monitor_dashboard as dashboard
    row = {'id': 'shioaji:on_demand_snapshots', 'status': 'current',
           'freshness': {'state': 'stale', 'age_seconds': 400000},
           'automation_eligible': False, 'eta': {'state': 'unknown'}}
    operation, execution, _ = dashboard._operation_state(row, {'mode': 'on_demand'})
    assert (operation, execution) == ('reference', 'on_demand')
    checks = dashboard._monitor_integrity_checks(
        [{**row, 'operation_state': operation, 'in_active_scope': False}], active_data_endpoints=0)
    assert checks['state'] == 'pass'


def test_crypto_feature_catalog_separates_reference_from_deferred_scope(
    tmp_path: Path,
) -> None:
    catalog_dir = tmp_path / "data_okx/1m"
    catalog_dir.mkdir(parents=True)
    (catalog_dir / "okx_historical_feature_catalog.json").write_text(
        json.dumps(
            {
                "catalog": [
                    {
                        "id": "one_minute_candle_archive",
                        "download_status": "excluded_duplicate",
                    },
                    {
                        "id": "orderbook_400_5000_archive",
                        "download_status": "separate_extreme_archive",
                    },
                    {
                        "id": "current_open_interest",
                        "download_status": "excluded_snapshot",
                    },
                    {
                        "id": "liquidation_orders",
                        "download_status": "excluded_unreconstructable",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )

    raw_rows = dashboard._crypto_feature_sources(tmp_path, now=datetime.now(UTC))
    rows = dashboard._enrich_and_sort_rows(
        raw_rows,
        now=datetime.now(UTC),
        refresh_services={},
    )
    by_id = {row["id"]: row for row in rows}

    assert by_id["okx-feature:one_minute_candle_archive"]["operation_state"] == (
        "reference"
    )
    assert (
        by_id["okx-feature:orderbook_400_5000_archive"]["operation_state"] == "deferred"
    )
    assert by_id["okx-feature:current_open_interest"]["operation_state"] == ("deferred")
    assert by_id["okx-feature:liquidation_orders"]["operation_state"] == "deferred"


@pytest.mark.parametrize("provider", ["okx", "binance"])
@pytest.mark.parametrize("feature_receipt", ["valid", "absent", "invalid"])
def test_crypto_feature_freshness_does_not_follow_candle_catalog(
    tmp_path: Path, provider: str, feature_receipt: str,
) -> None:
    import csv

    now = datetime(2026, 9, 27, tzinfo=UTC)
    old = now - timedelta(hours=12)
    root = tmp_path / f"data_{provider}/1m"
    root.mkdir(parents=True)
    catalog = root / f"{provider}_historical_feature_catalog.json"
    catalog.write_text(json.dumps({"generated_at_utc": now.isoformat(), "catalog": [
        {"id": "trade_candles_1m", "download_status": "included"},
        {"id": "mark_price_candles_1m", "download_status": "included"},
    ]}))
    report = root / "historical_feature_report.csv"
    with report.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["stage_status_json", "coverage_json"])
        writer.writeheader()
        writer.writerow({"stage_status_json": json.dumps({"mark_price": "ok"}),
                         "coverage_json": json.dumps({"mark_price": {"rows": 12}})})
    os.utime(report, (old.timestamp(), old.timestamp()))
    (root / "download_summary.json").write_text(json.dumps({
        "ended_at_utc": now.isoformat(),
        "historical_feature_report_is_current_run": False,
        "status_counts": {"updated": 1}, "symbol_count": 1,
    }))
    if feature_receipt != "absent":
        (root / "download_summary.historical_features.json").write_text(json.dumps({
            "ended_at_utc": old.isoformat(),
            "historical_feature_report_is_current_run": feature_receipt == "valid",
        }))
    rows = {r["title"]: r for r in dashboard._crypto_feature_sources(tmp_path, now=now)}
    assert rows["trade_candles_1m"]["status"] == "current"
    feature = rows["mark_price_candles_1m"]
    assert feature["status"] != "current"
    assert feature["coverage"]["current"] == 1
    assert feature["latest_at_utc"] == (
        None if feature_receipt == "invalid" else dashboard._iso(old)
    )
    if feature_receipt == "invalid":
        assert feature["status"] == "waiting"
        assert feature["eta"]["state"] != "complete"
    # Touching/replacing endpoint definitions alone must be a semantic no-op.
    before = deepcopy(rows)
    os.utime(catalog, (now.timestamp() + 3600, now.timestamp() + 3600))
    assert {r["title"]: r for r in dashboard._crypto_feature_sources(tmp_path, now=now)} == before
    if feature_receipt == "valid":
        summary = root / "download_summary.historical_features.json"
        # Either publication ordering must not combine a new clock with an old
        # report/summary and incorrectly advertise completed feature refresh.
        summary.write_text(json.dumps({
            "ended_at_utc": now.isoformat(),
            "historical_feature_report_is_current_run": True,
        }))
        current = {r["title"]: r for r in dashboard._crypto_feature_sources(tmp_path, now=now)}
        assert current["mark_price_candles_1m"]["latest_at_utc"] == dashboard._iso(old)
        summary.write_text(json.dumps({
            "ended_at_utc": (now + timedelta(days=1)).isoformat(),
            "historical_feature_report_is_current_run": True,
        }))
        current = {r["title"]: r for r in dashboard._crypto_feature_sources(tmp_path, now=now)}
        assert current["mark_price_candles_1m"]["latest_at_utc"] is None
        assert current["mark_price_candles_1m"]["status"] == "waiting"
        summary.write_text(json.dumps({
            "ended_at_utc": old.isoformat(),
            "historical_feature_report_is_current_run": True,
        }))
        os.utime(report, (now.timestamp(), now.timestamp()))
        current = {r["title"]: r for r in dashboard._crypto_feature_sources(tmp_path, now=now)}
        assert current["mark_price_candles_1m"]["latest_at_utc"] == dashboard._iso(old)


def test_crypto_catalog_without_acquisition_cannot_claim_fresh_candles(tmp_path: Path) -> None:
    root = tmp_path / "data_okx/1m"
    root.mkdir(parents=True)
    (root / "okx_historical_feature_catalog.json").write_text(json.dumps({
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "catalog": [{"id": "trade_candles_1m", "download_status": "included"}],
    }))
    row = dashboard._crypto_feature_sources(tmp_path, now=datetime.now(UTC))[0]
    assert row["status"] == "waiting"
    assert row["latest_at_utc"] is None
    assert row["freshness"]["state"] == "unknown"
    (root / "download_summary.json").write_text(json.dumps({
        "ended_at_utc": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
    }))
    row = dashboard._crypto_feature_sources(tmp_path, now=datetime.now(UTC))[0]
    assert row["status"] == "waiting"
    assert row["latest_at_utc"] is None


@pytest.mark.parametrize("counts,expected", [
    ({"failed": 1}, "degraded"), ({"repair_required": 1}, "degraded"),
    ({"updated": 1, "failed": 1}, "degraded"), ({}, "waiting"),
    ({"skipped_empty": 1}, "waiting"), ({"updated": 0}, "waiting"),
    ({"updated": 1}, "current"), ({"skipped_up_to_date": 1}, "current"),
])
def test_crypto_candle_completed_clock_is_not_success_proof(tmp_path, counts, expected):
    root = tmp_path / "data_okx/1m"
    root.mkdir(parents=True)
    now = datetime(2026, 9, 27, tzinfo=UTC)
    (root / "okx_historical_feature_catalog.json").write_text(json.dumps({
        "catalog": [{"id": "trade_candles_1m", "download_status": "included"}],
    }))
    (root / "download_summary.json").write_text(json.dumps({
        "ended_at_utc": now.isoformat(), "status_counts": counts,
    }))
    row = dashboard._crypto_feature_sources(tmp_path, now=now)[0]
    assert row["status"] == expected
    assert (row["eta"]["state"] == "complete") == (expected == "current")


def test_product_storage_presence_is_not_a_completion_denominator(
    tmp_path: Path,
) -> None:
    config = tmp_path / "configs"
    config.mkdir()
    storage = tmp_path / "data_fixture"
    storage.mkdir()
    (config / "data_product_granularities.json").write_text(
        json.dumps(
            {
                "products": [
                    {
                        "id": "fixture",
                        "title": "Fixture",
                        "provider": "fixture",
                        "granularities": [
                            {
                                "granularity": "daily",
                                "implementation": "implemented",
                                "storage_path": "data_fixture",
                            }
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    row = dashboard._product_granularity_sources(
        tmp_path, now=datetime(2026, 8, 20, tzinfo=UTC)
    )[0]

    assert row["storage_present"] is True
    assert row["completion_receipt_present"] is False
    assert row["coverage"] is None
    assert row["status"] == "waiting"


def test_local_daily_projection_deferral_keeps_last_good_dates_and_uncertain_eta(tmp_path):
    config = tmp_path / "configs"
    config.mkdir()
    (config / "data_product_granularities.json").write_text(json.dumps({"products": [{
        "id": "fixture", "provider": "Bybit", "granularities": [{
            "granularity": "daily", "implementation": "implemented_materialized", "parent_dataset": "bybit",
            "summary_path": "summary.json", "progress_path": "progress.json",
        }],
    }]}))
    now = datetime(2026, 12, 5, 15, tzinfo=UTC)
    (tmp_path / "summary.json").write_text(json.dumps({
        "output_contract": "logical_symbol_daily_v1", "last_data_date": "2026-12-03", "row_count": 50,
        "ended_at_utc": "2026-12-05T08:00:00+00:00", "status_counts": {"failed": 1, "updated": 2},
    }))
    progress = tmp_path / "progress.json"
    progress.write_text(json.dumps({
        "state": "source_deferred", "updated_at_utc": "2026-12-05T12:00:00+00:00", "current": 1, "total": 3,
    }))
    row = dashboard._product_granularity_sources(tmp_path, now=now)[0]
    assert row["status"] == "deferred" and row["data_through"] == "2026-12-03"
    assert row["rows"] == 50 and row["eta"]["estimated_complete_at_utc"] is None
    progress.write_text(json.dumps({"state": "source_deferred", "updated_at_utc": "2026-12-05T07:00:00+00:00"}))
    assert dashboard._product_granularity_sources(tmp_path, now=now)[0]["status"] == "degraded"


def test_storage_group_rollup_cannot_hide_unable_child() -> None:
    group = {
        "id": "group:fixture",
        "status": "current",
        "status_label": "current",
        "eta": dashboard._complete_eta(),
        "warnings": [],
    }
    children = [
        {"parent_id": "group:fixture", "operation_state": "complete"},
        {"parent_id": "group:fixture", "operation_state": "unable"},
        {"parent_id": "group:fixture", "operation_state": "deferred"},
    ]

    dashboard._rollup_storage_groups([group], children)

    assert group["status"] == "blocked"
    assert group["child_operation_counts"]["deferred"] == 1
    assert group["active_child_endpoint_count"] == 2
    assert group["eta"]["state"] == "blocked"


def test_cex_group_uses_same_canonical_1m_progress_as_product_row() -> None:
    group = {
        "id": "group:bybit",
        "status": "updating",
        "status_label": "running",
        "coverage": dashboard._coverage(16, 815, unit="項", label="tqdm"),
        "eta": {"state": "estimating", "remaining_seconds": 200},
        "warnings": [],
    }
    children = [
        {
            "id": "product:bybit_perpetuals:1m",
            "parent_id": "group:bybit",
            "scope": "product_granularity",
            "granularity": "1m",
            "operation_state": "catching_up",
            "execution_state": "running",
            "coverage": dashboard._coverage(600, 815, unit="symbol", label="目前批次"),
            "eta": {"state": "estimating", "remaining_seconds": 200},
        }
    ]

    dashboard._rollup_storage_groups([group], children)

    assert group["coverage"]["current"] == 600
    assert group["coverage_source_endpoint_id"] == children[0]["id"]


def test_fred_crypto_macro_is_registered_and_daily_scheduled() -> None:
    root = Path(__file__).resolve().parents[1]
    packed = json.loads(
        (root / "configs/data_sync/packed_datasets.json").read_text(encoding="utf-8")
    )
    free_sources = json.loads(
        (root / "configs/free_public_data_sources.json").read_text(encoding="utf-8")
    )

    assert any(item["dataset"] == "fred-crypto-macro" for item in packed["datasets"])
    assert any(
        item["id"] == "fred_crypto_macro_initial_releases"
        and item["dataset_group"] == "fred-crypto-macro"
        for item in free_sources["sources"]
    )
    assert dashboard._AUTOMATION_PROFILES["group:fred-crypto-macro"][
        "service_keys"
    ] == ("registered_daily",)


def test_real_product_registry_keeps_active_granularities_and_retired_history() -> None:
    root = Path(__file__).resolve().parents[1]
    registry = json.loads(
        (root / "configs/data_product_granularities.json").read_text(encoding="utf-8")
    )

    assert registry["contract"]["canonical_granularities"] == ["daily", "1m", "tick"]
    assert registry["contract"]["crypto_active_intraday_granularity"] == "1m"
    assert len(registry["products"]) >= 16
    for product in registry["products"]:
        rows = product["granularities"]
        if product["id"] == "pepperstone_fx_cfd":
            assert len(rows) == 1 and rows[0]["granularity"] == "daily"
            assert rows[0]["implementation"] == "retired_archive"
            assert rows[0]["acquisition_enabled"] is False
            assert product["provider"] == "Yahoo Finance"
            continue
        assert [row["granularity"] for row in rows] == [
            "daily",
            "1m",
            "tick",
        ]
    active_crypto_products = {
        "okx_perpetual_swaps",
        "bybit_perpetuals",
        "binance_usdm_perpetuals",
    }
    inactive_crypto_products = {
        "coinbase_spot",
        "kraken_spot",
        "bitfinex_spot_derivatives",
        "hyperliquid_perpetuals",
        "deribit_derivatives",
    }
    by_product = {item["id"]: item for item in registry["products"]}
    for product_id in active_crypto_products:
        tick = by_product[product_id]["granularities"][2]
        assert tick["implementation"] == "deferred_by_user_1m_only"
        assert tick["acquisition_enabled"] is False
        assert tick["stream"] is False
    for product_id in inactive_crypto_products:
        for granularity in by_product[product_id]["granularities"]:
            assert granularity["implementation"] == "deferred_by_user_exchange_scope"
            assert granularity["acquisition_enabled"] is False
            assert granularity.get("stream", False) is False


def test_registered_refresh_reuses_downloaders_and_preserves_tw_snapshot_owner() -> (
    None
):
    root = Path(__file__).resolve().parents[1]
    runner = (root / "scripts/run_registered_data_refresh.sh").read_text(
        encoding="utf-8"
    )
    taifex = (root / "scripts/run_taifex_auxiliary_daily.sh").read_text(
        encoding="utf-8"
    )
    assert "RUN_TW_PUBLIC_DATA=0" in runner
    assert 'YAHOO_ASSETS="us_stocks forex"' in runner
    assert 'YAHOO_ASSETS=""' in runner
    assert "RUN_YAHOO=0" in runner
    assert "RUN_CEX_PERP=1" in runner
    assert "CRYPTO_TAIL_ONLY=1" in runner
    daily_scope = runner.split("  daily|daily-deferred)", 1)[1].split("    ;;", 1)[0]
    assert '--retry-delay-of "$daily_run_id"' in daily_scope
    assert 'sleep "$retry_delay"' in daily_scope
    assert 'resume_args=(--deferred-of "$2")' in daily_scope
    intraday_scope = runner.split("  intraday)", 1)[1].split("    ;;", 1)[0]
    backfill_scope = runner.split("  backfill)", 1)[1].split("    ;;", 1)[0]
    assert "CRYPTO_HISTORICAL_FEATURES=0" in daily_scope
    assert "CRYPTO_HISTORICAL_FEATURES=0" in intraday_scope
    assert "CRYPTO_HISTORICAL_FEATURES=1" in backfill_scope
    assert 'OKX_WORKERS="${BACKFILL_OKX_WORKERS:-8}"' in backfill_scope
    assert 'BYBIT_WORKERS="${BACKFILL_BYBIT_WORKERS:-8}"' in backfill_scope
    assert 'BINANCE_WORKERS="${BACKFILL_BINANCE_WORKERS:-12}"' in backfill_scope
    assert 'BINANCE_FEATURE_WORKERS="${BACKFILL_BINANCE_FEATURE_WORKERS:-8}"' in backfill_scope
    assert "registered-backfill" in runner
    assert "CRYPTO_TAIL_ONLY=0" in runner
    assert "registered_backfill" in dashboard._REFRESH_UNITS
    assert (
        "registered_backfill"
        in dashboard._AUTOMATION_PROFILES["group:okx"]["service_keys"]
    )
    assert "RUN_CRYPTO_REFERENCE=1" in runner
    assert "RUN_FREE_PUBLIC_CONTEXT=0" in runner
    assert "RUN_COINMETRICS_COMMUNITY=0" in runner
    assert "RUN_CRYPTO_DAILY_MATERIALIZE=0" in runner
    assert "RUN_FRED_CRYPTO_MACRO=1" in runner
    assert "CRYPTO_ACTIVE_INTRADAY_GRAIN=1m" in runner
    assert "RUN_CRYPTO_TRADE_TICKS=0" in runner
    assert "RUN_CRYPTO_ORDER_BOOK=0" in runner
    assert "RUN_CRYPTO_LIQUIDATIONS=0" in runner
    assert "run_daily_all_markets.sh" in runner
    daily_runner = (root / "downloader/run_daily_all_markets.sh").read_text(
        encoding="utf-8"
    )
    assert "download_free_public_context.py" in daily_runner
    assert "download_coinmetrics_community.py" in daily_runner
    assert "download_crypto_keyed_context.py" in daily_runner
    assert "run_free_public_context_incremental" in daily_runner
    assert "run_coinmetrics_community_incremental" in daily_runner
    assert "run_crypto_reference_incremental" in daily_runner
    assert "run_fred_crypto_macro_daily" in daily_runner
    assert 'CRYPTO_COLUMNAR_THREADS="${CRYPTO_COLUMNAR_THREADS:-2}"' in daily_runner
    assert "download_fred_crypto_macro_vintages.py" in daily_runner
    assert (
        'CRYPTO_ACTIVE_INTRADAY_GRAIN="${CRYPTO_ACTIVE_INTRADAY_GRAIN:-1m}"'
        in daily_runner
    )
    assert "crypto event acquisition is deferred" in daily_runner
    assert "okx_perpetuals run_okx_perp_incremental" in daily_runner
    assert "bybit_perpetuals run_bybit_perp_incremental" in daily_runner
    assert "binance_perpetuals run_binance_perp_incremental" in daily_runner
    assert "cex run_cex_incremental" not in daily_runner
    assert "refresh_tw_public_live_snapshot.py" not in runner
    assert "download_taifex_option_daily_history.py" in taifex
    assert "download_taifex_recent_index_derivatives_ticks.py" in taifex
    assert "download_taifex_final_settlement_history.py" in taifex
