from datetime import UTC, datetime
import json
import sqlite3

import pytest

from downloader import finmind_report_files as files
from downloader.finmind_errors import SourceError


class Limiter:
    def __init__(self):
        self.waits = 0
        self.deferrals = []

    def wait(self):
        self.waits += 1

    def defer(self, seconds):
        self.deferrals.append(seconds)


class Response:
    def __init__(self, status, body=b'', headers=None):
        self.status_code, self.body, self.headers = status, body, headers or {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def iter_content(self, _size):
        yield self.body


class Session:
    def __init__(self, *responses):
        self.responses = iter(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return next(self.responses)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    from downloader import download_finmind_free
    calls = []
    monkeypatch.setattr(download_finmind_free, '_record_request_start', lambda *a: calls.append(a))
    root = tmp_path/'sponsor'
    root.mkdir()
    row = dict(stock_id='2330', year=2025, quarter=4, category='financial_report', period='2025-12-31')
    return root, row, Limiter(), calls


def redirect():
    return Response(307, headers={'Location': 'https://finmind.us-southeast-1.linodeobjects.com/statement.pdf?signature=private'})


@pytest.mark.parametrize('body,kind', [(b'%PDF-1.7\n'+b'x'*200, 'pdf'),
    (bytes.fromhex('d0cf11e0a1b11ae1')+b'x'*200, 'doc')])
def test_private_originals_are_cas_and_use_one_account_call(setup, body, kind, monkeypatch):
    root, row, limiter, calls = setup
    session = Session(redirect(), Response(200, body, {'ETag': 'v1'}))
    result = files.fetch(root, row, 'private-token', limiter, session=session)
    assert result['media_type'] == kind
    assert (root/result['object_path']).read_bytes() == body
    assert len(calls) == limiter.waits == 1
    assert session.calls[0][1]['params']['report_category'] == 'financial_report'
    assert session.calls[1][1]['headers']['Authorization'] is None
    assert session.calls[1][1]['auth'] == ()
    assert 'signature=' not in json.dumps(result)
    assert result['historical_publication_time'] is None
    con = sqlite3.connect(':memory:'); con.row_factory = sqlite3.Row
    files.seed(con, ['2330'], datetime(2026,11,16,tzinfo=UTC))
    files._commit(con, root, row, result)
    receipt, _ = files._accepted(root, row)
    assert receipt['sha256'] == result['sha256']
    hash_object = files.sha256_file
    hashed = []
    monkeypatch.setattr(files, 'sha256_file', lambda path: hashed.append(path) or hash_object(path))
    second = Session(redirect(), Response(304))
    cached = files.fetch(root, row, 'token', limiter, session=second)
    assert cached['unchanged']
    assert hashed == [root / result['object_path']]
    assert second.calls[1][1]['headers']['If-None-Match'] == 'v1'
    assert len(list((root/'report_files/objects').rglob('*.'+kind))) == 1


def test_conditional_response_never_accepts_local_object_changed_after_hash(setup):
    root, row, limiter, _ = setup
    body = b'%PDF-1.7\n' + b'x' * 200
    original = files.fetch(root, row, 'token', limiter,
        session=Session(redirect(), Response(200, body, {'ETag': 'v1'})))
    with sqlite3.connect(':memory:') as con:
        files.seed(con, ['2330'], datetime(2026, 11, 16, tzinfo=UTC))
        files._commit(con, root, row, original)

    class MutatingResponse(Response):
        def __enter__(self):
            (root / original['object_path']).write_bytes(body[:-1] + b'y')
            return self

    with pytest.raises(ValueError, match='cached_report_changed_during_refresh'):
        files.fetch(root, row, 'token', limiter, session=Session(redirect(), MutatingResponse(304)))


def test_missing_is_not_complete_and_limits_are_shared(setup):
    root,row,limiter,_ = setup
    assert files.fetch(root,row,'token',limiter,session=Session(Response(404)))['state'] == 'source_missing'
    with pytest.raises(SourceError, match='rate_limited'):
        files.fetch(root,row,'token',limiter,session=Session(Response(429,headers={'Retry-After':'72'})))
    assert limiter.deferrals == [72]


def test_corrupt_cached_original_recovers_and_preserves_bad_evidence(setup):
    root,row,limiter,_=setup;body=b'%PDF-1.7\n'+b'x'*200
    first=files.fetch(root,row,'token',limiter,session=Session(redirect(),Response(200,body)))
    con=sqlite3.connect(':memory:');files.seed(con,['2330'],datetime(2026,11,16,tzinfo=UTC))
    files._commit(con,root,row,first)
    (root/first['object_path']).write_bytes(b'corrupt-original')
    recovered=files.fetch(root,row,'token',limiter,session=Session(redirect(),Response(200,body)))
    assert recovered['recovered_corrupt_object'] is True
    assert (root/recovered['object_path']).read_bytes()==body
    assert next((root/'report_files/quarantine').glob('*.pdf')).read_bytes()==b'corrupt-original'


@pytest.mark.parametrize('location', ['https://evil.test/report.pdf', 'http://finmind.linodeobjects.com/report',
                                      'https://u:p@finmind.linodeobjects.com/report'])
def test_redirect_cannot_leak_bearer(setup, location):
    root,row,limiter,_ = setup
    session = Session(Response(307, headers={'Location':location}))
    with pytest.raises(Exception):
        files.fetch(root,row,'token',limiter,session=session)
    assert len(session.calls) == 1


def test_html_and_oversized_originals_do_not_publish(setup, monkeypatch):
    root,row,limiter,_ = setup
    for body in (b'<html>'+b'x'*200, b'%PDF-'+b'x'*500):
        monkeypatch.setattr(files,'MAX_BYTES',300)
        with pytest.raises(ValueError):
            files.fetch(root,row,'token',limiter,session=Session(redirect(),Response(200,body)))
    assert not list(root.rglob('*.part'))
    assert not (root/'report_files/receipts').exists()


def test_seeding_is_incremental_and_never_has_future_periods():
    con=sqlite3.connect(':memory:')
    now=datetime(2026,11,16,tzinfo=UTC)
    files.seed(con,['2330','2330','TAIEX','006208'],now)
    count=con.execute('SELECT count(*) FROM report_file_tasks').fetchone()[0]
    assert count == 13*5+3
    files.seed(con,['2330'],now)
    assert con.execute('SELECT count(*) FROM report_file_tasks').fetchone()[0] == count
    assert con.execute("SELECT count(*) FROM report_file_tasks WHERE period>'2026-11-16' OR (category='annual_report' AND quarter<>4)").fetchone()[0] == 0
    assert files.status(con)['states'] == {'pending':count}


def test_six_digit_tdr_issuer_is_not_lost_from_historical_universe():
    con=sqlite3.connect(':memory:')
    files.seed(con,['911608','2330','006208'],datetime(2026,11,16,tzinfo=UTC))
    assert con.execute('SELECT DISTINCT stock_id FROM report_file_tasks ORDER BY stock_id').fetchall()==[('2330',),('911608',)]


def test_refresh_preempts_history_and_selection_uses_bounded_index_frontiers():
    con=sqlite3.connect(':memory:');now=datetime(2026,11,16,tzinfo=UTC)
    files.seed(con,['2330','2317'],now)
    con.execute("UPDATE report_file_tasks SET state='complete',next_check_at_utc='2026-11-15T00:00:00+00:00' "
                "WHERE stock_id='2330' AND year=2025 AND quarter=1")
    selected=files._next_rows(con,now,3)
    assert selected[0]['stock_id']=='2330' and selected[0]['year']==2025 and selected[0]['quarter']==1
    assert len(selected)==3 and selected[1]['period']=='2026-09-30'
    plan=con.execute("EXPLAIN QUERY PLAN SELECT * FROM report_file_tasks INDEXED BY report_file_pending_frontier "
                     "WHERE state='pending' ORDER BY period DESC,stock_id,category LIMIT 8").fetchall()
    assert any('report_file_pending_frontier' in row[3] for row in plan)
    assert not any('TEMP B-TREE' in row[3] for row in plan)


def test_native_tuple_connection_batch_and_due_priority(setup,monkeypatch):
    from downloader import download_finmind_complement as owner,finmind_account,finmind_scheduling,finmind_pacing
    root,_,limiter,_=setup
    account={'tier':'SponsorPro','official_requests_per_hour':20000}
    monkeypatch.setattr(owner,'_snapshot_ids',lambda *a:['2330'])
    monkeypatch.setattr(owner,'_official_delisted_ids',lambda *a:set())
    monkeypatch.setattr(finmind_account,'refresh_dispatch_account',lambda account,*a:account)
    native_ready = False
    monkeypatch.setattr(finmind_pacing,'work_conserving',lambda *a:native_ready)
    monkeypatch.setattr(finmind_pacing,'live_priority_ready',lambda *a:native_ready)
    budgets=[]
    def budget(*a,**kwargs):
        budgets.append(kwargs)
        return dict(allowed=not reservation['ready_requests'] or kwargs['priority_pacing_verified'],
                    remaining=20,reserve=3)
    monkeypatch.setattr(finmind_account,'backfill_budget',budget)
    monkeypatch.setattr(finmind_scheduling,'protected_stock_opening',lambda *a:False)
    reservation={'reserve_requests':3,'ready_requests':0}
    monkeypatch.setattr(finmind_scheduling,'incremental_reservation',lambda *a:reservation)
    observed=[]
    def fetch(*args,**kwargs):
        observed.append(args[1])
        return {'state':'source_missing','next_check_at_utc':'2099-01-01T00:00:00+00:00'}
    monkeypatch.setattr(files,'fetch',fetch)
    class Capacity:
        def sample(self):return {'state':'admitted'}
    con=sqlite3.connect(':memory:')
    result=files.run_batch(con,root,'token',account,limiter,Capacity(),maximum=4,workers=2)
    assert result['attempted_this_run']==4
    assert result['states']['source_missing']==4
    assert len(observed)==4
    reservation['ready_requests']=1
    result=files.run_batch(con,root,'token',account,limiter,Capacity(),maximum=4)
    assert result['attempted_this_run']==0
    assert result['pause_reason']=='incremental_reserve'
    native_ready=True
    result=files.run_batch(con,root,'token',account,limiter,Capacity(),maximum=4,workers=2)
    assert result['attempted_this_run']==4
    assert budgets[-1]['priority_pacing_verified'] is True
    assert budgets[-1]['fixed_incremental_requests']==3
    checks=[]
    def own_primary_ready(now):
        checks.append(now)
        return len(checks)>1
    result=files.run_batch(con,root,'token',account,limiter,Capacity(),maximum=8,workers=2,
                           primary_ready=own_primary_ready)
    assert result['attempted_this_run']==2
    assert result['pause_reason']=='primary_ready'


def test_report_file_downgrade_before_dispatch_holds_original_queue(setup, monkeypatch):
    from downloader import download_finmind_complement as owner, finmind_account, finmind_scheduling
    root,_,limiter,_=setup
    monkeypatch.setattr(owner, '_snapshot_ids', lambda *_args: ['2330'])
    monkeypatch.setattr(owner, '_official_delisted_ids', lambda *_args: set())
    monkeypatch.setattr(finmind_account, 'refresh_dispatch_account',
                        lambda account, *_args: {**account, 'tier': 'Free', 'official_requests_per_hour': 600})
    monkeypatch.setattr(finmind_scheduling, 'protected_stock_opening', lambda *_args: False)
    monkeypatch.setattr(files, 'fetch', lambda *_args, **_kw: pytest.fail('download admitted on reduced tier'))
    class Capacity:
        def sample(self): return {'state': 'admitted'}
    with sqlite3.connect(':memory:') as conn:
        result = files.run_batch(conn, root, 'test-only',
                                 {'tier': 'SponsorPro', 'official_requests_per_hour': 20000},
                                 limiter, Capacity(), maximum=3)
    assert result['pause_reason'] == 'not_entitled'
    assert result['attempted_this_run'] == 0 and result['states']['pending'] > 0
