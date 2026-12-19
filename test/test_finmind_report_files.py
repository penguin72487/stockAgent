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


def _seed_report(setup):
    root, row, limiter, _ = setup
    con = sqlite3.connect(root / 'queue.sqlite3')
    files.seed(con, ['2330'], datetime(2026, 11, 16, tzinfo=UTC))
    body = b'%PDF-1.7\n' + b'x'*200
    first = files.fetch(root, row, 'fixture', limiter,
                        session=Session(redirect(), Response(200, body, {'ETag': '註記-v1'})))
    first['next_check_at_utc'] = None
    files._commit(con, root, row, first)
    con.commit()
    receipt = files._receipt(root, row)
    revision = receipt.parent / 'revisions' / (receipt.stem+'-'+first['sha256']+'.json')
    assert receipt.read_bytes() == revision.read_bytes() == (
        json.dumps(first, ensure_ascii=False, indent=2) + '\n').encode()
    return con, first, receipt, revision


def _replay_one(setup, con, monkeypatch):
    from downloader import download_finmind_complement as owner, finmind_account, finmind_scheduling
    root, row, limiter, _ = setup
    monkeypatch.setattr(owner, '_snapshot_ids', lambda *_: ['2330'])
    monkeypatch.setattr(owner, '_official_delisted_ids', lambda *_: set())
    monkeypatch.setattr(finmind_account, 'refresh_dispatch_account', lambda account, *_: account)
    monkeypatch.setattr(finmind_account, 'backfill_budget', lambda *a, **kw: dict(allowed=True, remaining=8, reserve=1))
    monkeypatch.setattr(finmind_scheduling, 'protected_stock_opening', lambda *_: False)
    monkeypatch.setattr(finmind_scheduling, 'incremental_reservation', lambda *_: {'reserve_requests': 1})
    monkeypatch.setattr(files, 'fetch', lambda *a, **kw: pytest.fail('retained replay issued a network request'))
    files.seed(con, ['2330'], datetime.now(UTC))
    with con:
        con.execute("UPDATE report_file_tasks SET state='source_missing', next_check_at_utc=NULL")
        con.execute("UPDATE report_file_tasks SET state='pending', checked_at_utc=NULL, receipt_path=NULL, "
                    "error_code='not_recovered' WHERE stock_id=? AND year=? AND quarter=? AND category=?",
                    (row['stock_id'], row['year'], row['quarter'], row['category']))
    return files.run_batch(con, root, 'fixture', {'tier':'SponsorPro','official_requests_per_hour':20000}, limiter,
                           files.SimpleNamespace(sample=lambda: {'state': 'admitted'}), maximum=1, workers=1)


def _capture(root, receipt):
    from stockagent.data_sync import packed_snapshots as packed
    info = receipt.lstat()
    entry = packed._SourceEntry(path=receipt.relative_to(root).as_posix(), kind='file', mode=info.st_mode,
                               size=info.st_size, source_stat=packed._source_stat(info))
    return packed._open_source_entry(root, entry)


def test_pending_replay_preserves_packer_and_advances_real_sqlite(setup, monkeypatch):
    root = setup[0]
    con, first, receipt, revision = _seed_report(setup)
    before = [files.signature(p) for p in (receipt, revision)]
    expected = receipt.read_bytes()
    with _capture(root.parent, receipt) as reading:
        result = _replay_one(setup, con, monkeypatch)
        assert reading.read() == expected
    assert [files.signature(p) for p in (receipt, revision)] == before
    assert result['reused_this_run'] == 1 and result['attempted_this_run'] == 0
    with sqlite3.connect(root / 'queue.sqlite3') as fresh:
        assert fresh.execute("SELECT checked_at_utc, next_check_at_utc, receipt_path, error_code "
                             "FROM report_file_tasks WHERE state='complete'").fetchall() == [
            (first['source_checked_at_utc'], None, str(receipt.relative_to(root)), None)]
    con.close()


@pytest.mark.parametrize('code',[304,200])
def test_recheck_preserves_packer_and_updates_its_original_queue(setup,code):
    root, row, limiter, _ = setup
    con, first, receipt, revision = _seed_report(setup)
    initial = [files.signature(p) for p in (receipt,revision)]
    response = Response(code,b'%PDF-1.7\n'+b'x'*200,{'ETag':'註記-v1'})
    refresh = files.fetch(root,row,'fixture',limiter,session=Session(redirect(),response))
    assert refresh['sha256']==first['sha256']
    with _capture(root.parent,receipt) as f, con:
        files._commit(con,root,row,refresh)
        assert f.read()==receipt.read_bytes()
    assert [files.signature(p) for p in (receipt,revision)]==initial
    assert json.loads(receipt.read_bytes())==json.loads(revision.read_bytes())==first
    with sqlite3.connect(root/'queue.sqlite3') as fresh:
        assert fresh.execute("SELECT checked_at_utc,next_check_at_utc,error_code FROM report_file_tasks "
                             "WHERE state='complete'").fetchall()==[
            (refresh['source_checked_at_utc'], refresh['next_check_at_utc'],None)]
    assert json.loads(json.dumps(refresh))==dict(refresh)
    con.close()


def test_native_correction_still_fences_packer_and_retains_first_revision(setup):
    from stockagent.data_sync import packed_snapshots as packed
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    initial=files.signature(revision)
    response=Response(200,b'%PDF-1.7\n'+b'y'*200,{'ETag':'v2'})
    changed=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),response))
    assert first['sha256']!=changed['sha256']
    with pytest.raises(packed.SnapshotError,match='source file changed while packing'):
        with _capture(root.parent,receipt),con:
            files._commit(con,root,row,changed)
    assert json.loads(receipt.read_bytes())==changed
    assert files.signature(revision)==initial and json.loads(revision.read_bytes())==first
    assert len(list(revision.parent.glob('*.json')))==2
    assert files._accepted(root,row)[0]==changed
    con.close()


def test_etag_rotation_for_unchanged_body_reaches_the_next_conditional_request(setup):
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    before=files.signature(receipt)
    req=Session(redirect(),Response(200,b'%PDF-1.7\n'+b'x'*200,{'ETag':'rotated'}))
    refreshed=files.fetch(root,row,'fixture',limiter,session=req)
    with con:
        files._commit(con,root,row,refreshed)
    assert files.signature(receipt)!=before
    assert refreshed['sha256']==first['sha256'] and json.loads(revision.read_bytes())==first
    next_req=Session(redirect(),Response(304))
    verified=files.fetch(root,row,'fixture',limiter,session=next_req)
    assert next_req.calls[1][1]['headers']['If-None-Match']=='rotated'
    before=files.signature(receipt)
    with con:
        files._commit(con,root,row,verified)
    assert files.signature(receipt)==before
    con.close()


@pytest.mark.parametrize('damage',['object','expected','time','revision'])
def test_revalidation_failures_do_not_claim_a_task(setup,damage):
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    expected=files._report_stamp(receipt)
    result=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),Response(304)))
    if damage=='object':
        obj=root/first['object_path']
        obj.rename(obj.with_suffix('.held'))
        obj.write_bytes(b'wrong')
    if damage=='expected':
        files.atomic_write_json(receipt,dict(first,etag='later'))
    if damage=='time':
        result['next_check_at_utc']='2099-01-01T00:00:00+00:00'
    if damage=='revision':
        files.atomic_write_json(revision,dict(first,bytes=1))
    before=con.total_changes
    observed=files.signature(receipt)
    with pytest.raises(ValueError):
        with con:
            files._commit(con,root,row,result,expected=expected)
    assert con.total_changes==before and files.signature(receipt)==observed
    con.close()


def test_304_is_not_permission_to_hide_a_semantic_change(setup):
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    result=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),Response(304)))
    result['probe_field']='mandatory'
    before=files.signature(receipt)
    files._commit(con,root,row,result)
    assert files.signature(receipt)!=before
    assert json.loads(receipt.read_bytes())['probe_field']=='mandatory'
    assert json.loads(revision.read_bytes())==first
    con.close()


def test_304_without_in_memory_proof_keeps_ordinary_direct_writer_contract(setup):
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    result=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),Response(304)))
    before=files.signature(receipt)
    files._publish_report(receipt,row,result,files._report_stamp(receipt))
    assert files.signature(receipt)!=before
    assert json.loads(receipt.read_bytes())==result and json.loads(revision.read_bytes())==first
    con.close()


def test_550_day_boundary_and_failed_retry_keep_original_head(setup,monkeypatch):
    from datetime import timedelta
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    class Fixed(datetime):
        instant=datetime.fromisoformat(row['period']).replace(tzinfo=UTC)+timedelta(days=550)
        @classmethod
        def now(cls,tz=None):
            return cls.instant
    monkeypatch.setattr(files,'datetime',Fixed)
    before=files.signature(receipt)
    with con:
        con.execute("UPDATE report_file_tasks SET state='source_missing' WHERE state='pending'")
        files._commit(con,root,row,dict(state='failed',error_code='rate_limited',
                         next_check_at_utc=(Fixed.instant+timedelta(minutes=2)).isoformat()))
    assert files._next_rows(con,Fixed.instant,1)==[]
    assert files._next_rows(con,Fixed.instant+timedelta(minutes=2),1)[0]['state']=='failed'
    for day in (550,551):
        Fixed.instant=datetime.fromisoformat(row['period']).replace(tzinfo=UTC)+timedelta(days=day,minutes=2)
        result=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),Response(304)))
        with con:
            files._commit(con,root,row,result)
        expected=(Fixed.instant+timedelta(days=1)).isoformat() if day==550 else None
        assert con.execute("SELECT next_check_at_utc,error_code FROM report_file_tasks "
                           "WHERE state='complete'").fetchall()==[(expected,None)]
        due=files._next_rows(con,Fixed.instant+timedelta(days=1),1)
        assert bool(due)==(day==550)
        assert files.signature(receipt)==before
    assert json.loads(revision.read_bytes())==first
    con.close()


def test_incomplete_queue_transaction_does_not_advance_freshness(setup):
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    result=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),Response(304)))
    initial=files.signature(receipt)
    with pytest.raises(RuntimeError):
        with con:
            files._commit(con,root,row,result)
            raise RuntimeError('lost commit')
    assert con.execute("SELECT checked_at_utc FROM report_file_tasks WHERE state='complete'").fetchall()==[
        (first['source_checked_at_utc'],)]
    assert files.signature(receipt)==initial
    with con:
        files._commit(con,root,row,result)
    assert con.execute("SELECT checked_at_utc FROM report_file_tasks WHERE state='complete'").fetchall()==[
        (result['source_checked_at_utc'],)]
    assert files.signature(receipt)==initial
    con.close()


def test_same_json_noncanonical_bytes_and_missing_revision(setup):
    root, row, *_ = setup
    con, first, receipt, revision = _seed_report(setup)
    canonical = receipt.read_bytes()
    receipt.write_text(json.dumps(first, ensure_ascii=True))
    noncanonical = files.signature(receipt)
    files._commit(con, root, row, first)
    assert files.signature(receipt) != noncanonical and receipt.read_bytes() == canonical
    current = files.signature(receipt)
    revision.rename(revision.with_suffix('.held'))
    files._commit(con, root, row, first)
    assert revision.read_bytes() == canonical and files.signature(receipt) == current
    con.close()


@pytest.mark.parametrize('target', ['head', 'revision', 'parent', 'revisions'])
def test_report_redirect_is_not_a_replay(setup, target):
    root, row, *_ = setup
    con, first, receipt, revision = _seed_report(setup)
    path = dict(head=receipt, revision=revision, parent=receipt.parent, revisions=revision.parent)[target]
    held = path.with_name('held')
    path.rename(held)
    path.symlink_to(held)
    before = con.total_changes
    with pytest.raises(ValueError, match='redirected'):
        files._commit(con, root, row, first)
    assert before == con.total_changes and path.is_symlink()
    con.close()


@pytest.mark.parametrize('kind', ['hardlink', 'fifo'])
def test_special_receipts_fail_closed(setup, kind):
    import os
    root, row, *_ = setup
    con, first, receipt, _ = _seed_report(setup)
    other = receipt.with_suffix('.other')
    if kind == 'hardlink':
        os.link(receipt, other)
    else:
        receipt.rename(other)
        os.mkfifo(receipt)
    with pytest.raises(ValueError, match='not_regular'):
        files._commit(con, root, row, first)
    con.close()


def test_foreign_and_colliding_revision_preserved(setup):
    root, row, *_ = setup
    con, first, receipt, revision = _seed_report(setup)
    stamp = files.signature(receipt)
    before = con.total_changes
    invalid = dict(first, request={**first['request'], 'data_id':'2317'})
    with pytest.raises(ValueError, match='identity_mismatch'):
        files._commit(con, root, row, invalid)
    files.atomic_write_json(revision, invalid)
    with pytest.raises(ValueError, match='revision_mismatch'):
        files._commit(con, root, row, first)
    assert json.loads(revision.read_bytes()) == invalid and files.signature(receipt) == stamp
    assert con.total_changes == before
    con.close()


def test_replacement_after_acceptance_cannot_be_rolled_back(setup, monkeypatch):
    con, first, receipt, _ = _seed_report(setup)
    accepted = files._accepted
    newer = dict(first, etag='not-the-same')
    def replace(*args):
        result = accepted(*args)
        assert result is not None
        files.atomic_write_json(receipt, newer)
        return result
    monkeypatch.setattr(files, '_accepted', replace)
    with pytest.raises(ValueError, match='receipt_changed'):
        _replay_one(setup, con, monkeypatch)
    assert json.loads(receipt.read_bytes()) == newer
    assert con.execute("SELECT count(*) FROM report_file_tasks WHERE state='complete'").fetchone()[0] == 0
    con.close()


def test_v1_missing_optional_label_and_malformed_request(setup):
    root, row, *_ = setup
    con, first, receipt, _ = _seed_report(setup)
    first.pop('dataset')
    first['request'].pop('dataset')
    files.atomic_write_json(receipt, first)
    before = files.signature(receipt)
    accepted, _ = files._accepted(root, row)
    files._commit(con, root, row, accepted)
    assert files.signature(receipt) == before
    for foreign in (dict(first, request=[]), dict(first, dataset='Other')):
        files.atomic_write_json(receipt, foreign)
        assert files._accepted(root, row) is None
    con.close()


def test_issuer_contention_defers_without_claiming(setup):
    import fcntl
    import os
    root, row, *_ = setup
    con, first, receipt, _ = _seed_report(setup)
    fd = os.open(receipt.parent, os.O_RDONLY | os.O_DIRECTORY)
    before = con.total_changes
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        with pytest.raises(BlockingIOError):
            files._commit(con, root, row, first)
        assert con.total_changes == before
    finally:
        os.close(fd)
    files._commit(con, root, row, first)
    assert con.total_changes == before + 1
    con.close()


def test_preexisting_shared_cas_generation_preserves_existing_cache_contract(setup):
    import os
    root,row,limiter,_=setup
    con,first,receipt,revision=_seed_report(setup)
    obj=root/first['object_path']
    os.link(obj,root/'same-object')
    before=files.signature(receipt)
    result=files.fetch(root,row,'fixture',limiter,session=Session(redirect(),Response(304)))
    with con:
        files._commit(con,root,row,result)
    assert files.signature(receipt)==before and json.loads(revision.read_bytes())==first
    con.close()
