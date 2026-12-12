from datetime import date
from types import SimpleNamespace

import pyarrow as pa

from downloader.artifact_io import atomic_write_parquet
from downloader.download_openbb_archive import Manifest,PlannerContext,make_task
from downloader import openbb_fred_deltas as fred
from scripts import queue_openbb_public_priority as priority


def test_wave_closure_reads_the_published_view_and_checks_current_source_revisions(tmp_path):
    import json
    import sqlite3
    import duckdb
    from scripts import openbb_l1_fred_long as projection
    with sqlite3.connect(':memory:') as source:
        source.executescript("""
            CREATE TABLE l1_compaction_segments(segment_id,output_path,output_rows,output_bytes,source_signature,
                schema_fingerprint,updated_at,source_files,endpoint,status);
            INSERT INTO l1_compaction_segments VALUES('part','/immutable',1,500,'hash','schema','t1',1,'economy.fred_series','success');
        """)
        directory=projection.receipt_directory(tmp_path)
        directory.mkdir(parents=True)
        revision=projection._hash([s.revision for s in projection._sources(source)])
        (directory/'current.json').write_text(json.dumps({'contract':projection.CONTRACT,'endpoint':fred.ENDPOINT,
            'source_segments':1,'rows':1,'source_revision_sha256':revision,'view_signature':'view',
            'first_date':'2026-12-06','last_date':'2026-12-06'}))
        assert fred._published_wave(tmp_path,source) is None
        with duckdb.connect(str(tmp_path/'openbb_l1.duckdb')) as query:
            query.execute("CREATE TABLE l1_catalog AS SELECT 'economy.fred_series' AS endpoint,'published' AS query_state,"
                          "1 AS segment_count,1 AS source_files,1 AS rows,'view' AS view_input_signature")
            query.execute("CREATE VIEW openbb_l1_economy_fred_series AS SELECT DATE '2026-12-06' AS observation_date")
        accepted=fred._published_wave(tmp_path,source)
        assert accepted['source_revision_sha256']==revision and accepted['query_rows']==1
        source.executescript("""
            CREATE TABLE tasks(task_id,active,plan_token,endpoint,status,kwargs_json,rows,updated_at);
            CREATE TABLE l1_compaction_members(task_id,segment_id,endpoint,source_rows,task_updated_at);
            INSERT INTO tasks VALUES('t',1,'p','economy.fred_series','success','{"end_date":"2026-12-06"}',1,'t1');
        """)
        assert fred._published_wave(tmp_path,source,plan_token='p',through='2026-12-06') is None
        source.execute("INSERT INTO l1_compaction_members VALUES('t','part','economy.fred_series',1,'t1')")
        assert fred._published_wave(tmp_path,source,plan_token='p',through='2026-12-06')['query_rows']==1
        source.execute("UPDATE l1_compaction_segments SET source_signature='corrected'")
        assert fred._published_wave(tmp_path,source) is None


def test_competing_planner_defers_before_loading_clients_or_modifying_the_queue(tmp_path, monkeypatch):
    state = tmp_path/'_state'
    state.mkdir()
    with (state/'public_priority.lock').open('a') as owner:
        priority.fcntl.flock(owner, priority.fcntl.LOCK_EX)
        def unexpected(*args):
            raise AssertionError('A competing planner opened the provider client')
        monkeypatch.setattr(priority, '_load_openbb', unexpected)
        assert priority.main(['--output-dir', str(tmp_path), '--apply', '--fred-only']) == 75
        assert list(state.iterdir()) == [state/'public_priority.lock']


def test_reporting_an_observation_wave_does_not_rebuild_or_advance_its_query_frontier(tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing
    prepared = []
    monkeypatch.setattr(fred, 'prepare_frontiers', prepared.append)
    with closing(sqlite3.connect(':memory:')) as db:
        db.executescript('''
            CREATE TABLE tasks(scope_key,status,endpoint,plan_token,active,kwargs_json,rows);
            INSERT INTO tasks VALUES('release=1/incremental=2026-12-06','success','economy.fred_search','p',1,'{}',10);
            INSERT INTO tasks VALUES('X','running','economy.fred_series','p',1,'{"end_date":"2026-12-06"}',0);
        ''')
        ctx = SimpleNamespace(output_dir=tmp_path, end_date='2026-07-18')
        cursor = {fred.CURSOR:{'1':'2026-12-06'}}
        def work():
            return fred.release_work(SimpleNamespace(connection=db),ctx,'p', end='2026-12-07',
                                     cursors=cursor, make_task=lambda *_: object())
        next_tasks, stats = work()
        assert next_tasks == [] and stats['observation_status']['running']['tasks'] == 1 and prepared == []
        assert cursor[fred.CURSOR]['1'] == '2026-12-06'
        db.execute("UPDATE tasks SET status='success' WHERE endpoint='economy.fred_series'")
        assert len(work()[0]) == 1 and prepared == [tmp_path]
        assert cursor[fred.CURSOR]['1'] == '2026-12-07'


def test_fred_release_tail_uses_local_last_observation_and_keeps_scope(tmp_path, monkeypatch):
    from downloader.download_openbb_archive import TaskResult, discover_followup_tasks

    state = tmp_path / '_state'
    state.mkdir()
    (state / 'fred_observation_frontiers.json').write_text('{"index_sha256":"fixture"}')
    monkeypatch.setattr(fred, '_read_frontiers', lambda *_: {'CPIAUCSL': date(2026, 6, 1)})
    ctx = PlannerContext({}, {'.economy.fred_series': ['fred']}, tmp_path,
        '2000-01-01','2026-07-18',[],[],[],[],[],None,set(),(),None)
    task = make_task(ctx,fred.SEARCH,'release=10/incremental=2026-12-06',
        {'release_id':10,fred.AFTER:'2026-07-18',fred.THROUGH:'2026-12-06'},('fred',))
    rows = [{'series_id':'CPIAUCSL','last_updated':'2026-11-01','observation_end':'2026-10-01'},
            {'series_id':'OLD','last_updated':'2026-07-01','observation_end':'2026-06-01'}]
    result = TaskResult(task,'success','fred',1000,task.output_path,1,records=rows)
    children = discover_followup_tasks(ctx,result)
    assert [child.scope_key for child in children] == ['CPIAUCSL']
    assert children[0].kwargs['start_date'] == '2026-06-02'
    assert children[0].kwargs['end_date'] == '2026-12-06'


def test_repaired_eia_source_owns_followups_without_reviving_failed_predecessor(tmp_path,monkeypatch):
    context=PlannerContext({}, {'commodity.petroleum_status_report':['eia']},tmp_path,
        '2000-01-01','2026-07-18',[],[],[],[],[],None,set(),(),None)
    endpoint='commodity.petroleum_status_report'
    base=make_task(context,endpoint,'category=retail_prices/table=all/adapter=official_eia_dnav_prices_v1',
        {'category':'retail_prices','table':'all','start_date':'2000-01-01','end_date':'2026-07-18'},('eia',))
    repaired=make_task(context,endpoint,base.scope_key+'/transport_retry=v1',base.kwargs,('eia',))
    monkeypatch.setattr(priority,'ENERGY_ROUTES',{})
    monkeypatch.setattr(priority,'_plan_endpoint',lambda *a:([base],SimpleNamespace(decision='included')))
    manifest=Manifest(tmp_path/'queue.sqlite3')
    try:
        manifest.upsert_tasks([base,repaired])
        manifest.connection.execute("UPDATE tasks SET active=0,status='failed' WHERE task_id=?",(base.task_id,))
        atomic_write_parquet(repaired.output_path,pa.table({'date':['2026-07-01'],'value':[3.5]}))
        manifest.connection.execute("UPDATE tasks SET status='success',rows=1 WHERE task_id=?",(repaired.task_id,))
        manifest.connection.commit()
        cursors={}
        restored,tails,report=priority.build_work(manifest,context,end='2026-11-16',cursors=cursors)
        assert len(restored)==len(tails)==1
        assert restored[0].kwargs['start_date']=='1900-01-01'
        assert restored[0].kwargs['end_date']=='1999-12-31'
        assert '/history-prefix-before=2000-01-01' in restored[0].scope_key
        assert '/transport_retry=v1/incremental=' in tails[0].scope_key
        manifest.upsert_tasks(restored+tails)
        restored,tails,_=priority.build_work(manifest,context,end='2026-11-16',cursors=cursors)
        assert restored==tails==[]
        assert manifest.connection.execute('SELECT active FROM tasks WHERE task_id=?',(base.task_id,)).fetchone()[0]==0
    finally:
        manifest.connection.close()


def test_eia_retired_xls_route_repairs_exact_window_once_and_keeps_accepted_base(tmp_path,monkeypatch):
    from downloader.openbb_eia_petroleum import LEGACY_CONTRACT
    endpoint='commodity.petroleum_status_report'
    context=PlannerContext({}, {endpoint:['eia']},tmp_path,'2000-01-01','2026-07-18',[],[],[],[],[],None,set(),(),None)
    fields={'category':'balance_sheet','table':'all','start_date':'2000-01-01','end_date':'2026-07-18'}
    base=make_task(context,endpoint,'category=balance_sheet/table=all',fields,('eia',))
    window={**fields,'start_date':'2026-06-14','end_date':'2026-12-10'}
    old=make_task(context,endpoint,base.scope_key+'/incremental=2026-12-10',window,('eia',))
    monkeypatch.setattr(priority,'ENERGY_ROUTES',{})
    monkeypatch.setattr(priority,'_plan_endpoint',lambda *a:([base],SimpleNamespace(decision='included')))
    manifest=Manifest(tmp_path/'queue.sqlite3')
    try:
        manifest.upsert_tasks([base,old])
        atomic_write_parquet(base.output_path,pa.table({'value':[1.0]}))
        manifest.connection.execute("UPDATE tasks SET status='success',rows=1 WHERE task_id=?",(base.task_id,))
        manifest.connection.execute("UPDATE tasks SET status='failed',error='Excel file format cannot be determined' WHERE task_id=?",(old.task_id,))
        cursors={base.task_id:{'task_id':old.task_id,'kwargs':window}}
        repairs,tails,log=priority.build_work(manifest,context,end='2026-12-11',cursors=cursors)
        assert len(repairs)==1 and not tails and repairs[0].kwargs==window
        assert repairs[0].scope_key==old.scope_key+'/adapter='+LEGACY_CONTRACT
        assert log[0]['supersedes_failed_task']==old.task_id and cursors[base.task_id]['task_id']==repairs[0].task_id
        manifest.upsert_tasks(repairs)
        assert priority.build_work(manifest,context,end='2026-12-11',cursors=cursors)[:2]==([],[])
        assert manifest.connection.execute('SELECT status FROM tasks WHERE task_id=?',(base.task_id,)).fetchone()[0]=='success'
    finally:
        manifest.connection.close()
