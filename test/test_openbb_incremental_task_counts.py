from datetime import datetime,timezone
import json
from pathlib import Path
import sqlite3

import pytest

from scripts.openbb_l1_source_journal import _install_journal,finish_source_audit,SourceAuditPlan,_latest_seq
from scripts.openbb_l1_task_counts import incremental_task_counts,TaskCountProofUnavailable,CURSOR_KEY


SQL="SELECT t.endpoint,COUNT(*),SUM(t.rows) FROM tasks AS t WHERE active=1 AND status='success' AND plan_token=? GROUP BY endpoint"
ALL_SQL="SELECT t.endpoint,COUNT(*),SUM(t.rows) FROM tasks AS t WHERE active=1 AND status='success' GROUP BY endpoint"


@pytest.fixture
def source(tmp_path,request):
    p=tmp_path/'source.sqlite3';c=sqlite3.connect(p)
    c.execute('PRAGMA journal_mode=WAL')
    row_layout=' WITHOUT ROWID' if getattr(request,'param',False) else ''
    c.executescript('''CREATE TABLE tasks(task_id TEXT PRIMARY KEY,active INTEGER,status TEXT,endpoint TEXT,
        output_path TEXT,rows INTEGER,updated_at TEXT,plan_token TEXT,attempts INTEGER)'''+row_layout+''';
        CREATE TABLE archive_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL,updated_at TEXT);
        INSERT INTO tasks VALUES('a',1,'success','e','a',4,'old','p',0);
        INSERT INTO tasks VALUES('b',1,'pending','e','b',0,'old','p',0);''')
    _install_journal(c,count_plan_changes=True)
    yield c,p
    c.close()


@pytest.mark.parametrize('source',[False,True],indirect=True)
def test_small_delta_does_not_scan_success_cohort(source):
    c,_=source
    c.executemany('INSERT INTO tasks VALUES(?,1,\'success\',\'e\',?,1,\'old\',\'p\',0)',
                  [(f'task-{i:05}',str(i)) for i in range(20000)])
    c.execute('CREATE INDEX schedule ON tasks(active,status,updated_at)');c.commit()
    incremental_task_counts(c,ALL_SQL,[])
    indexes=list(c.execute('PRAGMA index_list(tasks)'))
    c.executemany('UPDATE tasks SET rows=3 WHERE task_id=?',[(f'task-{i:05}',) for i in range(24)])
    c.execute("UPDATE tasks SET active=0 WHERE task_id='task-00000'")
    c.execute("UPDATE tasks SET status='pending' WHERE task_id='task-00001'")
    c.execute("DELETE FROM tasks WHERE task_id='task-00002'");c.commit()
    expected=list(c.execute(ALL_SQL))
    progress=[];trace=[];audit={}
    c.set_progress_handler(lambda:progress.append(1) or 0,100)
    c.set_trace_callback(trace.append)
    try:
        actual=incremental_task_counts(c,ALL_SQL,[],audit=audit)
    finally:
        c.set_progress_handler(None,0);c.set_trace_callback(None)
    assert actual==expected
    # Count source SQLite VM work, not just the number of supplied task IDs.
    # The scheduling index can otherwise visit every active/success task.
    assert len(progress)*100<20000
    assert audit['source_rows_queried']==24
    lookup=next(sql for sql in trace if 'task_id IN (' in sql)
    plan=[r[3] for r in c.execute('EXPLAIN QUERY PLAN '+lookup)]
    assert any('task_id=?' in detail for detail in plan),plan
    assert not any('active=? AND status=?' in detail for detail in plan),plan
    assert list(c.execute('PRAGMA index_list(tasks)'))==indexes


@pytest.mark.parametrize('mutation',[
    "INSERT INTO tasks VALUES('c',1,'success','e','c',7,'new','p',0)",
    "DELETE FROM tasks WHERE task_id='a'",
    "UPDATE tasks SET active=0 WHERE task_id='a'",
    "UPDATE tasks SET status='pending' WHERE task_id='a'",
    "UPDATE tasks SET endpoint='other' WHERE task_id='a'",
    "UPDATE tasks SET rows=9 WHERE task_id='a'",
    "UPDATE tasks SET rows=NULL WHERE task_id='a'",
    "UPDATE tasks SET plan_token='q' WHERE task_id='a'",
    "UPDATE tasks SET task_id='renamed' WHERE task_id='a'",
    "INSERT OR REPLACE INTO tasks VALUES('a',1,'success','e','a',8,'new','p',0)",
    "UPDATE OR REPLACE tasks SET task_id='b' WHERE task_id='a'",
])
def test_changed_tasks_use_old_contributions_without_full_source_query(source,mutation):
    c,p=source
    first={};assert incremental_task_counts(c,SQL,['p'],audit=first)==[('e',1,4)]
    assert first['state']=='initialized_baseline'
    c.execute(mutation);c.commit()
    expected=[tuple(row) for row in c.execute(SQL,['p'])]
    trace=[];c.set_trace_callback(trace.append);audit={}
    assert incremental_task_counts(c,SQL,['p'],audit=audit)==expected
    assert audit['state']=='incremental'
    assert audit['source_rows_queried']<=2
    assert not any('GROUP BY' in s.upper() and 'TASKS' in s.upper() for s in trace)
    c.set_trace_callback(None)
    assert incremental_task_counts(c,ALL_SQL,[],audit={})==[tuple(r) for r in c.execute(ALL_SQL)]
    assert incremental_task_counts(c,SQL,['q'],audit={})==[tuple(r) for r in c.execute(SQL,['q'])]


def test_time_and_unrelated_private_ddl_do_not_invalidate_counts(source):
    c,p=source;incremental_task_counts(c,SQL,['p'])
    c.execute('CREATE TABLE unrelated_private_state(x)');c.commit()
    audit={};assert incremental_task_counts(c,SQL,['p'],audit=audit)==[('e',1,4)]
    assert audit['state']=='unchanged' and audit['source_rows_queried']==0


def test_source_audit_prunes_only_after_both_consumers(source):
    c,p=source;incremental_task_counts(c,SQL,['p'])
    c.execute("UPDATE tasks SET rows=8 WHERE task_id='a'");c.commit()
    cutoff=_latest_seq(c);info=p.stat()
    plan=SourceAuditPlan('full','explicit_test',(),cutoff,c.execute('PRAGMA schema_version').fetchone()[0],
        info.st_dev,info.st_ino,'test',None)
    finish_source_audit(c,p,plan,now=datetime.now(timezone.utc))
    assert c.execute('SELECT COUNT(*) FROM l1_source_task_changes').fetchone()[0]>0
    assert incremental_task_counts(c,SQL,['p'])==[('e',1,8)]
    assert c.execute('SELECT COUNT(*) FROM l1_source_task_changes').fetchone()[0]==0


@pytest.mark.parametrize('damage',['journal_gap','hook','collation','state','private_row','unique'])
def test_missing_proofs_never_fall_back_to_complete_source_sql(source,damage):
    from scripts.openbb_l1_task_counts import cache_path
    c,p=source;incremental_task_counts(c,SQL,['p'])
    if damage=='journal_gap':
        c.execute("UPDATE tasks SET rows=8 WHERE task_id='a'")
        c.execute('DELETE FROM l1_source_task_changes');c.commit()
    elif damage=='hook':c.execute('DROP TRIGGER l1_source_task_plan_count_v1');c.commit()
    elif damage=='collation':c.execute('CREATE TRIGGER unknown_task_trigger AFTER UPDATE ON tasks BEGIN UPDATE tasks SET rows=0 WHERE task_id=NEW.task_id; END');c.commit()
    elif damage=='unique':c.execute('CREATE UNIQUE INDEX other_unique ON tasks(output_path)');c.commit()
    else:
        with sqlite3.connect(cache_path(c)) as private:
            if damage=='state':private.execute("UPDATE head SET sha256=?",('0'*64,))
            else:private.execute("DELETE FROM contributions WHERE task_id='a'")
        c.execute("UPDATE tasks SET rows=8 WHERE task_id='a'");c.commit()
    trace=[];c.set_trace_callback(trace.append)
    with pytest.raises(TaskCountProofUnavailable):incremental_task_counts(c,SQL,['p'])
    assert not any('GROUP BY' in s.upper() and 'TASKS' in s.upper() for s in trace)


def test_null_sum_overflow_and_recovery_preserve_source_values(source):
    c,p=source;c.execute("UPDATE tasks SET rows=NULL WHERE task_id='a'");c.commit()
    assert incremental_task_counts(c,SQL,['p'])==[('e',1,None)]
    c.execute("UPDATE tasks SET rows=? WHERE task_id='a'",(2**63-1,))
    c.execute("INSERT INTO tasks VALUES('c',1,'success','e','c',1,'now','p',0)");c.commit()
    with pytest.raises(sqlite3.OperationalError,match='overflow'):incremental_task_counts(c,SQL,['p'])
    assert c.execute("SELECT rows FROM tasks WHERE task_id='a'").fetchone()[0]==2**63-1
    c.execute("DELETE FROM tasks WHERE task_id='c'");c.commit()
    assert incremental_task_counts(c,SQL,['p'])==[('e',1,2**63-1)]


def test_caller_transaction_is_not_committed(source):
    c,p=source;incremental_task_counts(c,SQL,['p'])
    c.execute("UPDATE tasks SET rows=8 WHERE task_id='a'")
    with pytest.raises(TaskCountProofUnavailable):incremental_task_counts(c,SQL,['p'])
    assert c.in_transaction
    c.rollback()
    assert incremental_task_counts(c,SQL,['p'])==[('e',1,4)]


@pytest.mark.parametrize('layout',[1,2])
def test_old_completed_private_layouts_continue_without_new_source_baseline(source,layout):
    import hashlib
    from scripts.openbb_l1_task_counts import cache_path
    from stockagent.live.incremental_proof_map import ProofMap,address
    c,p=source;incremental_task_counts(c,SQL,['p'])
    with sqlite3.connect(cache_path(c)) as private:
        rows=private.execute('SELECT task_id,body,sha256 FROM contributions').fetchall()
        private.execute('DROP TABLE contributions')
        if layout==1:
            private.execute('CREATE TABLE contributions(task_id TEXT PRIMARY KEY,body BLOB NOT NULL,sha256 TEXT NOT NULL) WITHOUT ROWID')
            private.executemany('INSERT INTO contributions VALUES(?,?,?)',rows)
        else:
            private.execute('CREATE TABLE contributions(bucket TEXT NOT NULL,task_id TEXT NOT NULL,body BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(bucket,task_id)) WITHOUT ROWID')
            private.executemany('INSERT INTO contributions VALUES(?,?,?,?)',[(address(k)[:3],k,b,d) for k,b,d in rows])
        ProofMap.retire(private,'openbb.tasks');proof=ProofMap(private,'openbb.tasks');proof.update({k:d for k,_,d in rows})
        head=json.loads(private.execute('SELECT body FROM head').fetchone()[0]);head['tasks']=[proof.root,proof.size]
        body=json.dumps(head,ensure_ascii=False,separators=(',',':')).encode()
        private.execute('UPDATE head SET body=?,sha256=?',(body,hashlib.sha256(body).hexdigest()));private.execute(f'PRAGMA user_version={layout}')
    c.execute("UPDATE tasks SET rows=8 WHERE task_id='a'");c.commit()
    audit={};assert incremental_task_counts(c,SQL,['p'],audit=audit)==[('e',1,8)]
    assert audit['state']=='incremental' and audit['source_rows_queried']==1
