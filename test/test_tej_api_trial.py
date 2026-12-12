from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import gzip
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from downloader.http_transport import HttpResponse, HttpStatusError, sanitized_url
from downloader.tej_api import TejAPIError, TejTrialAPI, connect, sanitize_account
from downloader.tej_api_catalog import HEADERS, collect_catalog, publish_catalog
from downloader.download_tej_api import (_advance, run_queue, seed_queue, status,
    publish_financial_reference_fields, requeue_rejected_pages_once, repartition_expired_cursor,
    refresh_exhausted_row_quota)
from downloader.tej_api_ownership import FIELD_PAIRS, remaining_rectangles, record_price_coverage, EXPECTED_UNITS

NOW = datetime(2026, 10, 4, 2, tzinfo=UTC)
KEY = "test-only-not-a-real-key"


def account(**overrides):
    return {"key": KEY, "user": {"name": "PRIVATE NAME", "userId": "PRIVATE ACCOUNT",
        "tables": {"TRAIL/TAPRCD": {"tableId": "TRAIL/TAPRCD", "startUsageDate": "2018-01-01",
        "endUsageDate": "2099-12-31", "dataStartYear": 2018, "dataEndYear": 9999,
        "allowColumns": [], "conditions": ""}}}, "startDate": "2026-10-04", "endDate": "2027-01-04",
        "todayRows": 0, "todayReqCount": 0, "rowsDayLimit": 50_000, "reqDayLimit": 500,
        "lastStatTime": 1791064800000, "multiConn": False, **overrides}


class Transport:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request_bytes(self, url, **kwargs):
        self.calls.append((url, kwargs))
        result = self.responses.pop(0)
        if isinstance(result, Exception):
            raise result
        if isinstance(result, HttpResponse):
            return result
        return HttpResponse(200, json.dumps(result).encode(), {}, 1)


def client(tmp_path, *responses):
    api = TejTrialAPI(tmp_path / "api", KEY, transport=Transport(account(), *responses), now=lambda: NOW)
    api.authenticate()
    return api


def native(rows, cursor=None, columns=None):
    return {"datatable": {"columns": columns or [
        {"name": "coid", "type": "char(7)"}, {"name": "mdate", "type": "datetime"},
        {"name": "price", "type": "decimal(20,8)"}], "data": rows}, "meta": {"next_cursor_id": cursor}}


def test_account_identity_and_key_never_persist(tmp_path):
    api = client(tmp_path)
    text = (api.root / "account_status.json").read_text()
    assert KEY not in text and "PRIVATE NAME" not in text and "PRIVATE ACCOUNT" not in text
    assert len(json.loads(text)["tables"]) == 1
    assert api.transport.calls[0][1]["headers"] == HEADERS


def test_trial_caps_cannot_be_expanded_by_paid_response():
    clean = sanitize_account(account(rowsDayLimit=3_000_000, reqDayLimit=2000), now=NOW)
    assert clean["quota"]["rows_per_day"] == 50_000
    assert clean["quota"]["calls_per_day"] == 500


def test_cli_defers_before_credentials_or_queue_writes(tmp_path, monkeypatch):
    from downloader import download_tej_api as cli
    from scripts import check_acquisition_capacity as admission
    monkeypatch.setattr(admission, 'check_dispatch', lambda *_a, **_k: 75)
    monkeypatch.setattr(cli.TejTrialAPI, 'from_env', lambda *_a, **_k: pytest.fail('credentials must not be read'))
    root = tmp_path/'api'
    assert cli.main(['run', '--root', str(root), '--env', str(tmp_path/'env')]) == 75
    assert not root.exists()


def test_cli_holds_original_api_lock_during_initialization(tmp_path, monkeypatch):
    import fcntl
    from types import SimpleNamespace
    from downloader import download_tej_api as cli
    from scripts import check_acquisition_capacity as admission
    monkeypatch.setattr(admission, 'check_dispatch', lambda *_a, **_k: 0)
    root = tmp_path/'api'
    def initialized(path, env):
        with (path/'.api.lock').open('a+') as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return SimpleNamespace(root=path.resolve())
    monkeypatch.setattr(cli.TejTrialAPI, 'from_env', initialized)
    monkeypatch.setattr(cli, 'status', lambda _api: {'state': 'read'})
    assert cli.main(['status', '--root', str(root), '--env', str(tmp_path/'env')]) == 0


def test_status_keeps_working_under_ordinary_low_space(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from downloader import download_tej_api as cli
    from scripts import check_acquisition_capacity as admission
    from stockagent.data_sync import provider_workspace as placement
    monkeypatch.setattr(placement, 'check_path', lambda *_: None)
    monkeypatch.setattr(admission, 'check_dispatch', lambda *_a, **_k: pytest.fail('status should not require growth'))
    monkeypatch.setattr(cli.TejTrialAPI, 'from_env', lambda path, env: SimpleNamespace(root=path.resolve()))
    monkeypatch.setattr(cli, 'status', lambda _api: {'state': 'read'})
    assert cli.main(['status', '--root', str(tmp_path/'api'), '--env', str(tmp_path/'env')]) == 0


@pytest.mark.parametrize("value", [True, -1, "500", None, 1.5])
def test_invalid_limits_fail_closed(value):
    with pytest.raises(TejAPIError):
        sanitize_account(account(reqDayLimit=value), now=NOW)


def test_concurrent_reservations_do_not_overdraw_rows(tmp_path):
    api = client(tmp_path)
    def claim(_):
        try:
            return api._claim(10_000)[1]
        except TejAPIError:
            return 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        claims = list(pool.map(claim, range(8)))
    assert sum(claims) == 50_000
    assert status(api)["quota"]["rows_remaining"] == 0


def test_failed_or_lost_response_keeps_row_reservation(tmp_path):
    api = client(tmp_path, TimeoutError())
    with pytest.raises(TejAPIError, match="unknown_transport_outcome"):
        api.page("TRAIL/TAPRCD", {}, wanted_rows=10_000)
    assert status(api)["quota"]["rows_remaining"] == 40_000


def test_server_usage_plus_only_later_local_calls(tmp_path):
    api = client(tmp_path)
    clean = sanitize_account(account(todayRows=40_000, todayReqCount=200), now=NOW)
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT OR REPLACE INTO meta VALUES('account',?)", (json.dumps(clean),))
    api.now = lambda: NOW + timedelta(seconds=1)
    api._claim(5000)
    assert status(api)["quota"]["rows_used"] == 45_000
    assert status(api)["quota"]["calls_used"] == 201


def test_unconfirmed_midnight_does_not_release_reserved_quota(tmp_path):
    api = client(tmp_path)
    for _ in range(5):
        api._claim(10_000)
    api.now = lambda: NOW + timedelta(hours=18)
    assert status(api)["quota"]["rows_remaining"] == 0
    api.now = lambda: NOW + timedelta(hours=25)
    assert status(api)["quota"]["rows_remaining"] == 50_000


def _fresh_daily_account(api, observed, *, source_stat=None, rows=0, calls=0):
    account_info=account(todayRows=rows,todayReqCount=calls,
        lastStatTime=int((source_stat or observed).timestamp()*1000))
    clean=sanitize_account(account_info,now=observed)
    with closing(connect(api.root)) as con,con:
        con.execute("INSERT OR REPLACE INTO meta VALUES('account',?)",(json.dumps(clean),))


def test_fresh_official_daily_counter_releases_previous_day_only(tmp_path):
    api=client(tmp_path);previous=NOW-timedelta(hours=12)
    with closing(connect(api.root)) as con,con:
        con.execute("INSERT INTO requests VALUES(?,?,?,?,?,?)",
                    ('a'*32,api._account_id,previous.timestamp(),50_000,50_000,'received'))
    _fresh_daily_account(api,NOW,source_stat=NOW-timedelta(seconds=1))
    budget=status(api)['quota']
    assert budget['rows_remaining']==50_000 and budget['calls_used']==1
    assert budget['reset_basis']=='fresh_source_daily_counter_plus_local_calendar_guard'
    api.now=lambda:NOW+timedelta(seconds=1)
    api._claim(10_000)
    assert status(api)['quota']['rows_remaining']==40_000


@pytest.mark.parametrize('kind',['unknown','reserved','stale_snapshot','stale_clock','old_snapshot_day','data_after_stat'])
def test_unverified_counter_never_releases_rolling_reservation(tmp_path,kind):
    api=client(tmp_path);previous=NOW-timedelta(hours=12)
    state=kind if kind in {'unknown','reserved'} else 'received'
    if state=='unknown':state='unknown_transport_outcome'
    with closing(connect(api.root)) as con,con:
        con.execute("INSERT INTO requests VALUES(?,?,?,?,?,?)",('a'*32,api._account_id,
            (NOW-timedelta(seconds=1) if kind=='data_after_stat' else previous).timestamp(),50_000,
            50_000 if state=='received' else None,state))
    observed=NOW-timedelta(hours=2) if kind=='stale_snapshot' else (
        NOW-timedelta(days=1) if kind=='old_snapshot_day' else NOW)
    stat=observed-timedelta(minutes=10) if kind=='stale_clock' else (
        NOW-timedelta(seconds=5) if kind=='data_after_stat' else observed)
    _fresh_daily_account(api,observed,source_stat=stat)
    assert status(api)['quota']['rows_remaining']==0
    assert status(api)['quota']['reset_basis']=='calendar_plus_rolling_24h_until_vendor_reset_verified'


def test_exhausted_row_quota_refreshes_once_and_immediately_dispatches(tmp_path,monkeypatch):
    later=NOW+timedelta(hours=18)
    api=client(tmp_path,account(lastStatTime=int(later.timestamp()*1000)),
               native([['2330','2025-01-02T00:00:00Z',1]]))
    with closing(connect(api.root)) as con,con:
        con.execute("INSERT INTO requests VALUES(?,?,?,?,?,?)",
                    ('a'*32,api._account_id,NOW.timestamp(),50_000,50_000,'received'))
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('new','TRAIL/TAPRCD','{}',0,'pending')")
    api.now=lambda:later
    monkeypatch.setattr('downloader.tej_value_priority.refresh_if_due',lambda *a,**k:None)
    result=run_queue(api,max_pages=1)
    assert result['pages_received_this_run']==1
    assert len(api.transport.calls)==3  # initial info, one fresh info, one data page
    assert status(api)['stored_rows']==1


def test_date_boundary_refreshes_official_counter_even_with_recent_sample(tmp_path):
    before=datetime(2026,10,3,15,59,tzinfo=UTC);after=before+timedelta(minutes=2)
    args={'startDate':'2026-01-01'}
    transport=Transport(account(lastStatTime=int(before.timestamp()*1000),**args),
                        account(lastStatTime=int(after.timestamp()*1000),**args))
    api=TejTrialAPI(tmp_path/'api',KEY,transport=transport,now=lambda:before);api.authenticate()
    with closing(connect(api.root)) as con,con:
        con.execute("INSERT INTO requests VALUES(?,?,?,?,?,?)",
                    ('a'*32,api._account_id,(before-timedelta(seconds=10)).timestamp(),50_000,50_000,'received'))
    api.now=lambda:after
    with closing(connect(api.root)) as con:budget=api.budget(con,after)
    assert budget['rows_remaining']==0
    budget,refreshed=refresh_exhausted_row_quota(api,budget,after)
    assert refreshed and budget['rows_remaining']==50_000 and len(transport.calls)==2


def test_gzip_and_decimal_precision_are_preserved(tmp_path):
    body = b'{"datatable":{"columns":[{"name":"price","type":"decimal(20,8)"}],"data":[[123456789012.12345678]]},"meta":{"next_cursor_id":null}}'
    api = client(tmp_path, HttpResponse(200, gzip.compress(body), {"Content-Encoding": "gzip"}, 1))
    receipt = api.page("TRAIL/TAPRCD", {}, wanted_rows=1)
    assert (api.root / receipt["raw_path"]).read_bytes() == body
    assert pq.read_table(api.root / receipt["parquet_path"]).column(0)[0].as_py() == Decimal("123456789012.12345678")
    assert receipt["complete_query"] and not receipt["complete_history"]


@pytest.mark.parametrize("sentinel", ["", "-", "N/A", "not_a_number"])
def test_source_numeric_sentinels_are_not_zero_or_null(tmp_path, sentinel):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", sentinel]]))
    receipt = api.page("TRAIL/TAPRCD", {}, wanted_rows=1)
    frame = pq.read_table(api.root / receipt["parquet_path"])
    assert frame["price"][0].as_py() == sentinel
    assert receipt["physical_string_fallback_fields"] == ["price"]


def test_decimal_wider_than_declared_scale_is_not_rounded(tmp_path):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", "1.123456789"]]))
    receipt = api.page("TRAIL/TAPRCD", {}, wanted_rows=1)
    assert pq.read_table(api.root / receipt["parquet_path"])["price"][0].as_py() == "1.123456789"


def test_unlicensed_non_trial_table_is_rejected_without_call(tmp_path):
    api = client(tmp_path)
    with pytest.raises(TejAPIError, match="non_trial_table"):
        api.page("TWN/APRCD", {})
    assert len(api.transport.calls) == 1


def test_credentials_cannot_enter_receipt_params(tmp_path):
    api = client(tmp_path)
    with pytest.raises(TejAPIError, match="credential_must_not"):
        api.page("TRAIL/TAPRCD", {"api_key": "OTHER"})
    assert len(api.transport.calls) == 1


def test_same_cursor_can_advance_native_page_content(tmp_path):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", 1]], "same"),
                 native([["2330", "2025-01-03T00:00:00Z", 2]], "same"))
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('task','TRAIL/TAPRCD','{}',0,'running')")
    api.page("TRAIL/TAPRCD", {}, wanted_rows=1, task_id='task')
    receipt = api.page("TRAIL/TAPRCD", {"opts.cursor_id": "same"}, wanted_rows=1, task_id='task')
    assert receipt['rows'] == 1 and receipt['next_cursor'] == 'same'
    assert status(api)['stored_rows'] == 2


def test_repeated_native_page_is_blocked_even_if_cursor_rotates(tmp_path):
    rows = [["2330", "2025-01-02T00:00:00Z", 1]]
    api = client(tmp_path, native(rows, 'first'), native(rows, 'different'))
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('task','TRAIL/TAPRCD','{}',0,'running')")
    api.page('TRAIL/TAPRCD', {}, wanted_rows=1, task_id='task')
    with pytest.raises(TejAPIError, match='repeated_page_content'):
        api.page('TRAIL/TAPRCD', {'opts.cursor_id': 'first'}, wanted_rows=1, task_id='task')
    assert status(api)['stored_rows'] == 1


def test_cursor_request_cannot_guess_smaller_server_page_size(tmp_path):
    api = client(tmp_path)
    for _ in range(5):
        api._claim(9900)
    before = len(api.transport.calls)
    with pytest.raises(TejAPIError, match='waiting_page_budget'):
        api.page('TRAIL/TAPRCD', {'opts.cursor_id': 'opaque'}, wanted_rows=10000)
    assert len(api.transport.calls) == before


def test_page_bound_is_enforced(tmp_path):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", 1]] * 2))
    with pytest.raises(TejAPIError, match="provider_page_bound_exceeded"):
        api.page("TRAIL/TAPRCD", {}, wanted_rows=1)


def test_api_key_in_path_and_echo_are_redacted():
    url = "https://api.tej.com.tw/api/apiKeyInfo/" + KEY
    err = HttpStatusError(403, url, ("credential=" + KEY).encode())
    assert KEY not in str(err) and KEY.encode() not in err.body
    assert "[REDACTED]" in sanitized_url(url)


def test_http_rejection_keeps_private_diagnostic_without_key_or_cursor(tmp_path):
    cursor = 'test-private-cursor'
    api = client(tmp_path, HttpResponse(400, f'cursor expired {cursor}; key={KEY}'.encode(), {}, 1))
    with pytest.raises(TejAPIError, match='query_rejected'):
        api.page('TRAIL/TAPRCD', {'opts.cursor_id': cursor}, wanted_rows=1)
    path, = (api.root / 'diagnostics').glob('*.http-error.json')
    raw = path.read_text()
    assert KEY not in raw and cursor not in raw
    proof = json.loads(raw)
    assert proof['http_status'] == 400 and 'expired' in proof['body_preview']
    assert proof['credential_redaction'] == 'request_query_values_and_known_api_key'


@pytest.mark.parametrize('kind',['normal','oversize','invalid'])
def test_gzip_http_rejection_has_bounded_redacted_diagnostic(tmp_path,kind):
    cursor='test-private-cursor'
    body=(gzip.compress(f'cursor expired {cursor}; key={KEY}'.encode()) if kind=='normal' else
          gzip.compress(b'x'*65537) if kind=='oversize' else b'bad-gzip')
    api=client(tmp_path,HttpResponse(400,body,{'Content-Encoding':'gzip'},1))
    with pytest.raises(TejAPIError,match='query_rejected'):
        api.page('TRAIL/TAPRCD',{'opts.cursor_id':cursor},wanted_rows=1)
    path,=(api.root/'diagnostics').glob('*.http-error.json');raw=path.read_text();proof=json.loads(raw)
    assert KEY not in raw and cursor not in raw and proof['body_encoding']=='gzip'
    assert ('expired' in proof['body_preview']) if kind=='normal' else proof['body_preview'] is None


def _expired_cursor_fixture(tmp_path,*,single_day=False):
    error={'error':{'code':'PARM01','message':'Cursor Id不存在(opts.cursor_id)。'}}
    response=HttpResponse(400,gzip.compress(json.dumps(error,ensure_ascii=False).encode()),{'Content-Encoding':'gzip'},1)
    api=client(tmp_path,native([['2330','2025-01-15T13:30:00Z',1],
                                ['2450','2025-01-15T13:30:00Z',2]],'expired'),response)
    task_id='a'*32
    params={'mdate.gte':'2025-01-15' if single_day else '2025-01-01',
            'mdate.lte':'2025-01-15' if single_day else '2025-01-31',
            'coid.gte':'23','coid.lt':'25','opts.sort':'coid.asc'}
    with closing(connect(api.root)) as con,con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES(?,?,?,0,'running')",
                    (task_id,'TRAIL/TAPRCD',json.dumps(params,sort_keys=True)))
    page=api.page('TRAIL/TAPRCD',params,wanted_rows=2,task_id=task_id)
    with closing(connect(api.root)) as con,con:
        task=dict(con.execute('select * from tasks where id=?',(task_id,)).fetchone());_advance(con,task,page,api)
        con.execute("update tasks set state='running' where id=?",(task_id,))
    with pytest.raises(TejAPIError,match='query_rejected'):
        api.page('TRAIL/TAPRCD',{**params,'opts.cursor_id':'expired'},wanted_rows=2,task_id=task_id)
    with closing(connect(api.root)) as con,con:
        con.execute("update tasks set state='blocked',error_code='query_rejected' where id=?",(task_id,))
    from downloader.artifact_io import atomic_write_json
    atomic_write_json(api.root/'metadata'/'TAPRCD.json',{'filters':['coid','mdate']})
    return api,task_id,page,params


@pytest.mark.parametrize('single_day',[False,True])
def test_expired_cursor_repartitions_exact_scope_without_erasing_pages(tmp_path,single_day):
    api,task_id,page,params=_expired_cursor_fixture(tmp_path,single_day=single_day)
    before=len(api.transport.calls);result=repartition_expired_cursor(api,task_id)
    assert result['original_pages_preserved'] and result['full_child_scope_refetch_required']
    assert len(api.transport.calls)==before and len(result['child_ids'])==2
    with closing(connect(api.root)) as con:
        parent=dict(con.execute('select * from tasks where id=?',(task_id,)).fetchone())
        children=[json.loads(con.execute('select params_json from tasks where id=?',(child,)).fetchone()[0])
                  for child in result['child_ids']]
        assert parent['state']=='superseded_disjoint_partition' and parent['query_rows']==2
        assert con.execute('select count(*) from pages where task_id=?',(task_id,)).fetchone()[0]==1
    assert (api.root/page['raw_path']).is_file() and (api.root/page['parquet_path']).is_file()
    if single_day:
        assert children[0]['coid.lt']==children[1]['coid.gte']=='2450'
        assert children[0]['coid.gte']==params['coid.gte'] and children[1]['coid.lt']==params['coid.lt']
    else:
        assert children[0]['mdate.lt']==children[1]['mdate.gte']=='2025-01-17'
        assert all(child['mdate.lte']==params['mdate.lte'] for child in children)
        assert children[0]['mdate.gte']==params['mdate.gte']


def test_owner_repartitions_verified_expired_cursor_and_continues_children(tmp_path):
    api,task_id,_,_=_expired_cursor_fixture(tmp_path)
    requeue_rejected_pages_once(api,[task_id])
    error={'error':{'code':'PARM01','message':'Cursor Id不存在(opts.cursor_id)。'}}
    api.transport.responses.extend([account(),
        HttpResponse(400,gzip.compress(json.dumps(error,ensure_ascii=False).encode()),{'Content-Encoding':'gzip'},1),
        native([['2330','2025-01-15T13:30:00Z',1]]),native([['2450','2025-01-20T13:30:00Z',2]])])
    result=run_queue(api,max_pages=3)
    assert result['expired_cursor_repartitions_this_run']==1 and result['pages_received_this_run']==2
    with closing(connect(api.root)) as con:
        assert con.execute('select state from tasks where id=?',(task_id,)).fetchone()[0]=='superseded_disjoint_partition'
        assert con.execute("select count(*) from tasks where state='complete'").fetchone()[0]==2


@pytest.mark.parametrize('mutation',['wrong_error','wrong_intent','corrupt_page','missing_metadata','unbounded_entity'])
def test_expired_cursor_repartition_rejects_unproved_scope(tmp_path,mutation):
    api,task_id,page,params=_expired_cursor_fixture(tmp_path,single_day=mutation=='unbounded_entity')
    with closing(connect(api.root)) as con,con:
        task=dict(con.execute('select * from tasks where id=?',(task_id,)).fetchone());rid=task['active_request_id']
        if mutation=='unbounded_entity':
            params.pop('coid.gte');con.execute('update tasks set params_json=? where id=?',(json.dumps(params,sort_keys=True),task_id))
            p=api.root/'requests'/(rid+'.intent.json');v=json.loads(p.read_bytes());v['params'].pop('coid.gte');p.write_text(json.dumps(v))
    if mutation=='wrong_error':
        p=api.root/'diagnostics'/(rid+'.http-error.json');v=json.loads(p.read_bytes());v['body_preview']='{"error":{"code":"other"}}';p.write_text(json.dumps(v))
    elif mutation=='wrong_intent':
        p=api.root/'requests'/(rid+'.intent.json');v=json.loads(p.read_bytes());v['params']['opts.cursor_id']='foreign';p.write_text(json.dumps(v))
    elif mutation=='corrupt_page':(api.root/page['parquet_path']).write_bytes(b'corrupt')
    elif mutation=='missing_metadata':(api.root/'metadata'/'TAPRCD.json').unlink()
    with pytest.raises(ValueError):repartition_expired_cursor(api,task_id)
    with closing(connect(api.root)) as con:
        assert con.execute('select state from tasks where id=?',(task_id,)).fetchone()[0]=='blocked'
        assert con.execute('select count(*) from tasks').fetchone()[0]==1


def test_rejected_cursor_recheck_is_once_only_and_retains_prior_pages(tmp_path):
    api = client(tmp_path)
    task_id, request_id = 'a' * 32, 'b' * 32
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state,cursor,query_rows,actual_rows,"
                    "active_request_id,page_size,error_code) VALUES(?,?,?,?,'blocked',?,7,7,?,10,'query_rejected')",
                    (task_id, 'TRAIL/TAPRCD', '{}', 3, 'old-cursor', request_id))
        con.execute("INSERT INTO requests VALUES(?,?,?,?,?,?)",
                    (request_id, api._account_id, NOW.timestamp(), 10, 0, 'http_400'))
    intent = api.root / 'requests' / (request_id + '.intent.json')
    intent.parent.mkdir(exist_ok=True)
    intent.write_text(json.dumps({'request_id': request_id, 'task_id': task_id}))
    original = intent.read_bytes()
    result = requeue_rejected_pages_once(api, [task_id])
    assert result['queued'] == [task_id] and result['provider_requests_sent'] == 0
    assert requeue_rejected_pages_once(api, [task_id])['already_queued'] == [task_id]
    with closing(connect(api.root)) as con:
        task = dict(con.execute('SELECT * FROM tasks WHERE id=?', (task_id,)).fetchone())
        old = con.execute('SELECT state,actual_rows FROM requests WHERE id=?', (request_id,)).fetchone()
    assert (task['state'], task['cursor'], task['query_rows'], task['actual_rows'], task['priority']) == (
        'retry', 'old-cursor', 7, 7, 3)
    assert tuple(old) == ('http_400', 0) and intent.read_bytes() == original


def test_rejected_cursor_recheck_rejects_unknown_tasks_atomically(tmp_path):
    api = client(tmp_path)
    with pytest.raises(ValueError, match='missing'):
        requeue_rejected_pages_once(api, ['a' * 32])
    with closing(connect(api.root)) as con:
        assert not con.execute('SELECT 1 FROM tasks').fetchone()


def test_empty_page_stays_observed_empty_not_full_history(tmp_path):
    api = client(tmp_path, native([]))
    receipt = api.page("TRAIL/TAPRCD", {}, wanted_rows=1)
    assert receipt["rows"] == 0 and receipt["parquet_path"] is None
    assert receipt["complete_query"] and not receipt["complete_history"]


def test_successful_page_is_adopted_once(tmp_path):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", 1]], "next"))
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('task','TRAIL/TAPRCD','{}',0,'running')")
    receipt = api.page("TRAIL/TAPRCD", {}, wanted_rows=1, task_id="task")
    with closing(connect(api.root)) as con, con:
        task = dict(con.execute("SELECT * FROM tasks WHERE id='task'").fetchone())
        _advance(con, task, receipt, api); _advance(con, task, receipt, api)
        assert con.execute("SELECT query_rows,actual_rows FROM tasks WHERE id='task'").fetchone()[:] == (1, 1)


def test_full_budget_has_no_hourly_api_calls(tmp_path):
    api = client(tmp_path)
    for _ in range(5):
        api._claim(10_000)
    before = len(api.transport.calls)
    assert run_queue(api)["reason"] == "waiting_quota"
    assert len(api.transport.calls) == before


def test_one_scoped_400_does_not_stop_other_api_work(tmp_path,monkeypatch):
    api=client(tmp_path,account(),HttpResponse(400,b'bad filter',{},1),
               native([['2330','2025-01-02T00:00:00Z',1]]))
    with closing(connect(api.root)) as con,con:
        for tid,priority in [('bad',0),('good',1)]:
            con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES(?, 'TRAIL/TAPRCD','{}',?,'pending')",(tid,priority))
    monkeypatch.setattr('downloader.tej_value_priority.refresh_if_due',
                        lambda *a,**k:pytest.fail('API must not rescan provider inventories under its lock'))
    result=run_queue(api,max_pages=2)
    assert result['pages_received_this_run']==1 and result['scoped_rejections_this_run']=={'query_rejected':1}
    assert result['priority_refresh_owner']=='smart_wizard_background_last_committed_order'
    with closing(connect(api.root)) as con:
        assert con.execute("select state,error_code from tasks where id='bad'").fetchone()[:]==('blocked','query_rejected')
        assert con.execute("select state from tasks where id='good'").fetchone()[0]=='complete'


def test_repeated_scoped_400_circuit_preserves_remaining_call_quota(tmp_path,monkeypatch):
    error=HttpResponse(400,b'bad filter',{},1)
    api=client(tmp_path,account(),error,error,error)
    with closing(connect(api.root)) as con,con:
        for priority in range(4):
            con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES(?, 'TRAIL/TAPRCD','{}',?,'pending')",
                        (str(priority),priority))
    monkeypatch.setattr('downloader.tej_value_priority.refresh_if_due',lambda *a,**k:None)
    result=run_queue(api,max_pages=4)
    assert result['reason']=='repeated_scope_rejections'
    assert result['scoped_rejections_this_run']=={'query_rejected':3}
    with closing(connect(api.root)) as con:
        assert con.execute("select count(*) from tasks where state='blocked'").fetchone()[0]==3
        assert con.execute("select count(*) from tasks where state='pending'").fetchone()[0]==1
    assert len(api.transport.calls)==5  # Initial info, run info, three rejected pages.


@pytest.mark.parametrize('gate',['quota','cooldown','auth'])
def test_unavailable_api_skips_global_ranking_but_preserves_received_page_recovery(tmp_path,monkeypatch,gate):
    api=client(tmp_path,HttpResponse(403,b'PRIVATE BODY',{},1))
    if gate=='quota':
        for _ in range(5):api._claim(10_000)
    elif gate=='cooldown':
        with closing(connect(api.root)) as con,con:
            con.execute("INSERT OR REPLACE INTO meta VALUES('provider_cooldown_until',?)",
                        ((NOW+timedelta(seconds=60)).isoformat(),))
    recovered=[]
    monkeypatch.setattr(api,'recover_saved_pages',lambda:recovered.append(True))
    def unexpected_refresh(*args,**kwargs):
        pytest.fail('No acquisition eligibility: do not scan or rerank other providers')
    monkeypatch.setattr('downloader.tej_value_priority.refresh_if_due',unexpected_refresh)
    before=len(api.transport.calls)
    result=run_queue(api)
    assert result['reason']=={'quota':'waiting_quota','cooldown':'provider_cooldown','auth':'access_denied'}[gate]
    assert result['pages_received_this_run']==0 and recovered==[True]
    assert len(api.transport.calls)==before+(gate=='auth')


def test_retry_after_is_durable_and_suppresses_other_requests(tmp_path):
    api = client(tmp_path, HttpResponse(429, b'{}', {'Retry-After': '60'}, 1))
    with pytest.raises(TejAPIError, match='waiting_quota'):
        api.page('TRAIL/TAPRCD', {}, wanted_rows=10000)
    before = len(api.transport.calls)
    with pytest.raises(TejAPIError, match='provider_cooldown'):
        api.metadata('TRAIL/TAPRCD')
    result = run_queue(api)
    assert result['reason'] == 'provider_cooldown'
    assert result['next_attempt_utc'] == (NOW + timedelta(seconds=60)).isoformat()
    assert len(api.transport.calls) == before


def test_authentication_failure_is_visible_without_private_exception(tmp_path):
    api = client(tmp_path, HttpResponse(403, b'PRIVATE BODY', {}, 1))
    result = run_queue(api)
    assert result['reason'] == 'access_denied'
    assert 'PRIVATE BODY' not in (api.root / 'worker_status.json').read_text()


def test_stored_page_unblocks_only_its_local_materialization_failure(tmp_path, monkeypatch):
    api = client(tmp_path, native([['2330', '2025-01-02T00:00:00Z', 1]], None))
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('task','TRAIL/TAPRCD','{}',0,'running')")
    api.page('TRAIL/TAPRCD', {}, wanted_rows=1, task_id='task')
    with closing(connect(api.root)) as con, con:
        con.execute("UPDATE tasks SET state='blocked',error_code='local_materialization_failed' WHERE id='task'")
    monkeypatch.setattr(api, 'authenticate', lambda: {})
    run_queue(api)
    with closing(connect(api.root)) as con:
        assert con.execute("SELECT state,actual_rows FROM tasks WHERE id='task'").fetchone()[:] == ('complete', 1)
    assert status(api)['stored_rows'] == 1


def test_financial_dictionary_inventory_is_not_a_history_claim(tmp_path):
    import pyarrow as pa
    api = client(tmp_path)
    output = tmp_path / 'report'
    assert publish_financial_reference_fields(api, output)['account_dictionary_state'] == 'waiting_complete_native_query'
    dictionary = [{'id': 'TAIM1A', 'code': '1000', 'cname': '現金', 'ename': 'Cash', 'unit': 'T'}]
    pq.write_table(pa.Table.from_pylist(dictionary), api.root / 'dictionary.parquet')
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('dict','TRAIL/TAIACC','{}',0,'complete')")
        con.execute("INSERT INTO pages VALUES('ref','dict','TRAIL/TAIACC','raw','dictionary.parquet','receipt',1,'sha')")
    result = publish_financial_reference_fields(api, output)
    assert result['accounting_concepts'] == 1 and result['financial_series_definitions'] == 2
    assert not result['all_concept_histories_complete']
    assert 'source_dictionary_definition_not_value_history' in (output / 'financial_account_fields.csv').read_text()


def test_conflicting_native_revisions_never_reenable_exact_delegation(tmp_path):
    from downloader.tej_api_ownership import API_TABLE
    api = client(tmp_path)
    units = EXPECTED_UNITS
    columns = [{'name': name, 'unit': units.get(name, '-')} for name in ['coid', 'mdate', *(p[0] for p in FIELD_PAIRS)]]
    row = ['2330', '2025-01-02T00:00:00Z', *([1] * len(FIELD_PAIRS))]
    receipt = {'table_id': API_TABLE, 'request_id': 'old', 'physical_string_fallback_fields': []}
    record_price_coverage(api.root, receipt, [row], columns)
    changed = list(row); changed[2] = 2
    record_price_coverage(api.root, {**receipt, 'request_id': 'new'}, [changed], columns)
    record_price_coverage(api.root, receipt, [row], columns)
    with closing(connect(api.root)) as con:
        assert con.execute('SELECT field_mask,row_sha256 FROM native_coverage').fetchone()[:] == (0, None)


def test_ambiguous_or_changed_native_units_are_never_delegated(tmp_path):
    from downloader.tej_api_ownership import API_TABLE
    api = client(tmp_path)
    columns = [{'name': name, 'unit': EXPECTED_UNITS.get(name, '-')} for name in ['coid', 'mdate', *(p[0] for p in FIELD_PAIRS)]]
    next(c for c in columns if c['name'] == 'volume')['unit'] = 'S'
    row = ['2330', '2025-01-02T00:00:00Z', *([1] * len(FIELD_PAIRS))]
    record_price_coverage(api.root, {'table_id': API_TABLE, 'request_id': 'row'}, [row], columns)
    with closing(connect(api.root)) as con:
        mask = con.execute('SELECT field_mask FROM native_coverage').fetchone()[0]
    bits = {code: 1 << index for index, (code, _) in enumerate(FIELD_PAIRS)}
    assert not mask & bits['volume'] and not mask & bits['mv']
    assert mask & bits['open_d']


def test_local_materialization_recovers_without_another_provider_call(tmp_path, monkeypatch):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", 1]], "next"))
    original = __import__('downloader.tej_api', fromlist=['atomic_write_parquet']).atomic_write_parquet
    monkeypatch.setattr('downloader.tej_api.atomic_write_parquet', lambda *a, **k: (_ for _ in ()).throw(OSError('disk unavailable')))
    with pytest.raises(OSError):
        api.page("TRAIL/TAPRCD", {}, wanted_rows=1)
    before = len(api.transport.calls)
    monkeypatch.setattr('downloader.tej_api.atomic_write_parquet', original)
    result = api.recover_saved_pages()
    assert result['saved_pages_recovered'] == 1 and result['provider_requests_sent'] == 0
    assert len(api.transport.calls) == before
    assert status(api)['stored_rows'] == 1
    assert api.recover_saved_pages()['saved_pages_recovered'] == 0


def test_exact_pagination_ceiling_without_cursor_is_not_sold_as_complete(tmp_path):
    api = client(tmp_path)
    with closing(connect(api.root)) as con, con:
        params = {'mdate.gte': '2025-01-01', 'mdate.lte': '2025-01-31'}
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state,query_rows) VALUES('cap','TRAIL/TAPRCD',?,0,'running',40000)", (json.dumps(params),))
        task = dict(con.execute("SELECT * FROM tasks WHERE id='cap'").fetchone())
        _advance(con, task, {'request_id': 'page5', 'rows': 10000, 'next_cursor': None}, api)
        assert con.execute("SELECT state FROM tasks WHERE id='cap'").fetchone()[0] == 'superseded_disjoint_partition'
        assert con.execute("SELECT COUNT(*) FROM tasks WHERE state='pending'").fetchone()[0] == 2


def test_queue_recovery_adopts_the_active_response_exactly_once(tmp_path, monkeypatch):
    api = client(tmp_path, native([["2330", "2025-01-02T00:00:00Z", 1]], None))
    with closing(connect(api.root)) as con, con:
        con.execute("INSERT INTO tasks(id,table_id,params_json,priority,state) VALUES('task','TRAIL/TAPRCD','{}',0,'running')")
    api.page("TRAIL/TAPRCD", {}, wanted_rows=1, task_id='task')
    monkeypatch.setattr(api, 'authenticate', lambda: {})
    run_queue(api)
    with closing(connect(api.root)) as con:
        assert con.execute("SELECT state,actual_rows FROM tasks WHERE id='task'").fetchone()[:] == ('complete', 1)
    assert status(api)['stored_rows'] == 1


def test_quarterly_plan_does_not_make_daily_empty_queries(tmp_path):
    api = client(tmp_path)
    table = {"tableId": "TRAIL/TAIM1A", "access_state": "verified_nonempty",
             "actual_first": "2025-03-01T00:00:00Z", "actual_last": "2025-12-01T00:00:00Z",
             "rowCount": 2_000_000, "frequency": "quarterly_cumulative"}
    report = seed_queue(api, {"tables": [table]})
    assert report["tasks_inserted"] == 4 * 92
    with closing(connect(api.root)) as con:
        params = [json.loads(row[0]) for row in con.execute("SELECT params_json FROM tasks")]
    assert {p['mdate.gte'] for p in params} == {"2025-03-01", "2025-06-01", "2025-09-01", "2025-12-01"}
    assert seed_queue(api, {"tables": [table]})["tasks_inserted"] == 0


def test_public_catalog_adds_account_only_tables_without_sample_values(tmp_path):
    catalog = {"tables": [{"tableId": "TRAIL/TAPRCD", "groupName": "交易"}]}
    def detail(code):
        return {"tableId": code, "columns": [{"name": "coid", "type": "char(7)", "unit": "-"}],
                "samples": [{"secret_licensed_value": "MUST NOT PERSIST"}], "cName": code,
                "rowCount": 5, "minYear": 2018, "dataRange": "過去一年"}
    transport = Transport(catalog, detail("TRAIL/TAPRCD"), detail("TRAIL/TAAPRRENT"))
    result = collect_catalog(transport, now=NOW, entitled_table_ids=("TRAIL/TAPRCD", "TRAIL/TAAPRRENT"))
    publish_catalog(result, tmp_path / "inventory")
    assert result["table_count"] == 2 and result["public_catalog_table_count"] == 1
    assert "MUST NOT PERSIST" not in (tmp_path / "inventory/catalog.json").read_text()


def request():
    return {"smart_id": "TEJ Equity", "table": "TSE/OTC Unadjusted_Price(Daily)",
            "frequency": "daily", "source_key_mode": 2, "fields": [p[1] for p in FIELD_PAIRS[:3]],
            "catalog_fields": [p[1] for p in FIELD_PAIRS[:3]],
            "company_labels": ["2330=>TSMC", "1101=>Cement"],
            "date_labels": ["2024/12/31", "2025/01/02", "2026/01/02"]}


def cells(req):
    return {(field, company, period) for field in req['fields'] for company in req['company_labels'] for period in req['date_labels']}


def test_exact_scope_removes_only_observed_symbol_period_field():
    req = request()
    parts = remaining_rectangles(req, {("2330", "2025-01-02"): 1})
    actual = set()
    for part in parts:
        assert not actual & cells(part)
        actual |= cells(part)
    assert actual == cells(req) - {(FIELD_PAIRS[0][1], "2330=>TSMC", "2025/01/02")}
    assert any("2024/12/31" in p['date_labels'] for p in parts)
    assert any("2026/01/02" in p['date_labels'] for p in parts)


def test_no_proof_or_other_grid_never_delegates():
    req = request()
    assert remaining_rectangles(req, {}) is None
    for field, value in (("frequency", "monthly"), ("source_key_mode", 3), ("table", "Adjusted Price")):
        assert remaining_rectangles({**req, field: value}, {("2330", "2025-01-02"): 7}) is None


def test_durable_wizard_repartition_preserves_original_and_never_fakes_completion(tmp_path):
    from downloader.artifact_io import atomic_write_json
    from downloader.tej_history import connect as wizard_connect, compact_request, SOURCE_SCOPE_CONTRACT
    from downloader.tej_api_ownership import repartition_pending, record_price_coverage, CONTRACT
    from downloader.tej_planning import CONTRACT as PLAN
    from scripts.build_tej_smart_wizard_inventory import table_identity
    wizard = tmp_path / 'wizard'
    names = [pair[1] for pair in FIELD_PAIRS]
    smart, table = 'TEJ Equity', 'TSE/OTC Unadjusted_Price(Daily)'
    identifier, sha = table_identity(smart, table, names)
    req = {**request(), 'catalog_fields': names,
           'field_partition': {'contract': PLAN, 'field_range': [0, 3], 'catalog_fields': len(names)}}
    definition = {'table_id': identifier, 'smart_id': smart, 'name': table, 'schema_sha256': sha, 'fields_json': json.dumps(names)}
    with closing(wizard_connect(wizard)) as con, con:
        con.execute('INSERT INTO tables(table_id,smart_id,name,category,phase,frequency,query_type,schema_sha256,fields_json,state,work_grid_rows) VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                    (identifier, smart, table, 'Equity', 'P1', 'daily', 'Equity', sha, json.dumps(names), 'backfilling', 6))
        original = json.dumps(compact_request(req, definition))
        con.execute("INSERT INTO tasks(task_id,table_id,kind,phase,priority,request_json,state,expected_rows,scope_contract,work_expected_rows) VALUES('original',?,'download','P1',100,?,'pending',6,?,6)",
                    (identifier, original, SOURCE_SCOPE_CONTRACT))
    columns = [{'name': 'coid'}, {'name': 'mdate'}, *({'name': code, 'unit': {'open_d': 'NTD', 'close_d': 'NTD', 'volume': 'T', 'amount': 'NTD,T', 'outstanding': 'T'}.get(code, '-')} for code, _ in FIELD_PAIRS)]
    values = ['2330', '2025-01-02T00:00:00Z', *([None] * len(FIELD_PAIRS))]
    values[2] = 1
    record_price_coverage(wizard / 'api_trial_v1', {'table_id': 'TRAIL/TAPRCD', 'request_id': 'verified'}, [values], columns)
    atomic_write_json(wizard / 'api_source_allocation.json', {'contract': CONTRACT, 'enabled': True})
    with closing(wizard_connect(wizard)) as con, con:
        row = con.execute("SELECT * FROM tasks WHERE task_id='original'").fetchone()
        assert repartition_pending(con, wizard, row)
        saved = con.execute("SELECT * FROM tasks WHERE task_id='original'").fetchone()
        assert saved['request_json'] == original and saved['state'] == 'superseded_exact_api_scope_v1'
        assert saved['receipt_path'] is None and saved['actual_rows'] is None
        assert con.execute("SELECT COUNT(*) FROM tasks WHERE state='complete'").fetchone()[0] == 0
        assert con.execute('SELECT work_grid_rows FROM tables').fetchone()[0] == 11
        assert not repartition_pending(con, wizard, saved)
    audit = json.loads((wizard / 'source_allocation/original.json').read_text())
    assert audit['excluded_native_cells'] == 1
    assert audit['original_work_rows'] == 6 and audit['remaining_work_rows'] == 11
    assert not audit['fake_wizard_receipts']


@pytest.mark.parametrize("mask", range(8))
def test_exact_subtraction_matches_independent_field_mask(mask):
    req = request()
    parts = remaining_rectangles(req, {("2330", "2025-01-02"): mask})
    expected = cells(req) - {(pair[1], "2330=>TSMC", "2025/01/02") for i, pair in enumerate(FIELD_PAIRS[:3]) if mask & (1 << i)}
    assert set.union(set(), *(cells(part) for part in (parts if parts is not None else [req]))) == expected
