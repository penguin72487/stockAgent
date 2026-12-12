"""Persistent task contributions driven by the original mutation journal.

No source-side hooks are added. A source snapshot supplies changed task IDs
and their final values; the private authenticated index supplies the last
confirmed contribution. Source journal pruning honors this consumer's cursor.
The only complete source read is first enrollment of a new private index.
"""
from __future__ import annotations

from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

from scripts import openbb_l1_source_journal as journal
from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,ProofError,install,address,MIN_DEPTH


POLICY='openbb-task-contributions-v2'
CURSOR_KEY='l1_task_counts_cursor_v2'
APPLICATION_ID=0x53415443


class TaskCountProofUnavailable(RuntimeError):
    pass


def _encode(value):
    return json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def _sha(body):return hashlib.sha256(body).hexdigest()


def _route(key):
    return key if re.fullmatch('[0-9a-f]{64}',key) else address(key)


def _scope(sql,parameters):
    text=' '.join(sql.lower().split())
    text=re.sub(r'\s+indexed by [a-z0-9_]+','',text)
    text=re.sub(r'\bas (success_files|success_rows)\b','',text)
    text=text.replace('t.','')
    text=re.sub(r'\s+','',text)
    base="selectendpoint,count(*),sum(rows)fromtasksastwhereactive=1andstatus='success'"
    if text==base+'groupbyendpoint' and not parameters:return '*'
    if text==base+'andplan_token=?groupbyendpoint' and len(parameters)==1 and type(parameters[0]) is str:
        return 'p:'+_encode(parameters[0]).decode()
    raise TaskCountProofUnavailable('unsupported task count SQL contract')


def _source_contract(connection):
    from scripts.openbb_l1_status_counts import _task_count_marker
    from scripts import openbb_l1_unassigned_index as pending
    marker=_task_count_marker(connection)
    columns={r[1]:r for r in connection.execute('PRAGMA main.table_xinfo(tasks)')}
    used=('task_id','active','status','endpoint','rows','plan_token')
    if not set(used)<=columns.keys():raise TaskCountProofUnavailable('missing task count columns')
    for name in used:
        allowed=('INTEGER','INT','BIGINT') if name in ('active','rows') else ('TEXT',)
        if columns[name][2].upper() not in allowed:raise TaskCountProofUnavailable('unknown task affinity')
    definition=connection.execute("SELECT sql FROM main.sqlite_schema WHERE type='table' AND name='tasks'").fetchone()[0]
    if any(name.upper()!='BINARY' for name in re.findall(r'\bCOLLATE\s+([a-zA-Z0-9_]+)',definition,re.I)):
        raise TaskCountProofUnavailable('unknown task collation')
    unique=[];task_key_index=None
    for row in connection.execute('PRAGMA main.index_list(tasks)'):
        if not row[2]:continue
        escaped=row[1].replace("'","''")
        keys=[(r[2],r[4]) for r in connection.execute("PRAGMA main.index_xinfo('"+escaped+"')") if r[5]]
        if row[3]!='pk' or row[4] or keys!=[('task_id','BINARY')]:
            raise TaskCountProofUnavailable('replacement can delete unjournaled task IDs')
        unique.append(keys)
        task_key_index=row[1]
    if len(unique)!=1:raise TaskCountProofUnavailable('unknown task primary key')
    known={**journal._TRIGGERS,journal.PLAN_COUNT_TRIGGER:journal.PLAN_COUNT_SQL,
           journal.MONITOR_TRIGGER:journal.MONITOR_SQL,**pending._TRIGGERS}
    for name,sql in connection.execute("SELECT name,sql FROM main.sqlite_schema WHERE type='trigger' AND tbl_name='tasks'"):
        allowed=[known.get(name),pending._LEGACY_TRIGGERS.get(name)]
        if not any(s is not None and journal._canonical_sql(sql)==journal._canonical_sql(s) for s in allowed):
            raise TaskCountProofUnavailable('unknown task mutation trigger')
    contract=_sha(_encode([POLICY,[[n,columns[n][2],columns[n][5],columns[n][6]] for n in used],unique,
        sorted((n,journal._canonical_sql(s)) for n,s in {**journal._TRIGGERS,journal.PLAN_COUNT_TRIGGER:journal.PLAN_COUNT_SQL}.items())]))
    return marker,contract,task_key_index


def cache_path(connection):
    database=next(r[2] for r in connection.execute('PRAGMA database_list') if r[1]=='main')
    if not database:raise TaskCountProofUnavailable('persistent task database required')
    path=Path(database)
    return path.with_name('.'+path.name+'.l1-task-counts-v2.sqlite3')


def _cursor(connection):
    row=connection.execute('SELECT value FROM main.archive_meta WHERE key=?',(CURSOR_KEY,)).fetchone()
    if row is None:return None
    try:
        value=json.loads(row[0])
        if value['policy']!=POLICY or type(value['cutoff_seq']) is not int or value['cutoff_seq']<0:
            raise ValueError('cursor')
        return value
    except (ValueError,TypeError,KeyError) as error:raise TaskCountProofUnavailable('task cursor corrupt') from error


def _write_cursor(connection,seq,identity):
    body=_encode(dict(policy=POLICY,cutoff_seq=seq,database_identity=identity)).decode()
    connection.execute('INSERT INTO main.archive_meta(key,value,updated_at) VALUES(?,?,CURRENT_TIMESTAMP) '
        'ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at',(CURSOR_KEY,body))


def _contribution(row):
    task,endpoint,plan,rows=tuple(row)
    if (type(task) is not str or endpoint is not None and type(endpoint) is not str
            or plan is not None and type(plan) is not str
            or rows is not None and (type(rows) is not int or rows<0)):
        raise TaskCountProofUnavailable('task counts require integer nonnegative row cardinalities')
    return task,[plan,endpoint,rows]


def _group_changes(delta,value,sign,keys_cache):
    if value is None:return
    plan,endpoint,rows=value
    pair=(plan,endpoint)
    if pair not in keys_cache:
        encoded=_encode(endpoint).decode()
        keys_cache[pair]=(('*',encoded),('p:'+_encode(plan).decode(),encoded))
    for key in keys_cache[pair]:
        d=delta[key];d[0]+=sign;d[1]+=sign*int(rows is not None);d[2]+=sign*(rows or 0)


def _checked_row(connection,table,key,proof,layout=3):
    expected=proof.get_many([key])[key]
    if table=='contributions':
        row=(connection.execute('SELECT body,sha256 FROM contributions WHERE task_id=?',(key,)).fetchone()
             if layout==1 else connection.execute('SELECT body,sha256 FROM contributions WHERE bucket=? AND task_id=?',
                               (proof._address(key)[:MIN_DEPTH],key)).fetchone())
    else:raise ValueError('unknown task state table')
    if expected is None:
        if row is not None:raise TaskCountProofUnavailable('unproven task contribution')
        return None
    if row is None or row[1]!=expected or _sha(row[0])!=expected:
        raise TaskCountProofUnavailable('task contribution corrupt or missing')
    return private_json.loads(row[0])


def incremental_task_counts(connection,sql,parameters,*,audit=None):
    audit={} if audit is None else audit
    audit.update(policy=POLICY,state='repair_required',source_rows_queried=0,journal_rows=0,source_writer_hooks_added=0)
    if connection.in_transaction:raise TaskCountProofUnavailable('task count update requires an independent source snapshot')
    requested=_scope(sql,parameters)
    path=cache_path(connection)
    private=None;source_transaction=False
    try:
        marker,contract,task_key_index=_source_contract(connection)
        cursor=_cursor(connection)
        if cursor is None:
            with connection:
                connection.execute('BEGIN IMMEDIATE')
                _write_cursor(connection,0,marker[:2])
        elif cursor.get('database_identity')!=marker[:2]:
            raise TaskCountProofUnavailable('task cursor database identity changed')
        fresh=not path.exists()
        if fresh:
            fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
        info=path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
            raise TaskCountProofUnavailable('untrusted task count index')
        private=sqlite3.connect(path,timeout=30.)
        private.execute('PRAGMA synchronous=FULL')
        with private:
            private.execute('BEGIN IMMEDIATE')
            if fresh:
                private.execute(f'PRAGMA application_id={APPLICATION_ID}')
                private.execute('PRAGMA user_version=3')
                private.execute('CREATE TABLE head(id INTEGER PRIMARY KEY,body BLOB NOT NULL,sha256 TEXT NOT NULL)')
                private.execute('CREATE TABLE contributions(bucket TEXT NOT NULL,task_id TEXT NOT NULL,body BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(bucket,task_id)) WITHOUT ROWID')
                private.execute('CREATE TABLE aggregates(scope TEXT NOT NULL,endpoint TEXT NOT NULL,body BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(scope,endpoint)) WITHOUT ROWID')
                install(private)
            elif (private.execute('PRAGMA application_id').fetchone()[0]!=APPLICATION_ID
                    or private.execute('PRAGMA user_version').fetchone()[0] not in (1,2,3)):
                raise TaskCountProofUnavailable('unknown task count index')
            layout=private.execute('PRAGMA user_version').fetchone()[0]
            route='digest_or_sha256' if layout==3 else 'sha256'
            row=private.execute('SELECT body,sha256 FROM head WHERE id=1').fetchone()
            if not fresh and row is None:raise TaskCountProofUnavailable('interrupted initial task baseline needs explicit repair')
            if row is not None and _sha(row[0])!=row[1]:raise TaskCountProofUnavailable('task count checkpoint corrupt')
            head=private_json.loads(row[0]) if row else None
            connection.execute('BEGIN');source_transaction=True
            marker,contract,task_key_index=_source_contract(connection)
            cutoff=marker[-1]
            if head is not None and (head['identity']!=marker[:2] or head['contract']!=contract
                    or head['cutoff']>cutoff):
                raise TaskCountProofUnavailable('task count source contract or journal changed')
            if head is None:
                selected={};changed=[]
                audit['state']='initialized_baseline'
                task_proof=ProofMap(private,'openbb.tasks',route=route)
                head={'identity':marker[:2],'contract':contract,'cutoff':cutoff,'groups':{}}
            else:
                journal_rows=connection.execute(f'SELECT seq,task_id FROM main.{journal.JOURNAL_TABLE} WHERE seq>? AND seq<=? ORDER BY seq',
                                                (head['cutoff'],cutoff)).fetchall()
                if len(journal_rows)!=cutoff-head['cutoff'] or any(r[0]!=head['cutoff']+i+1 for i,r in enumerate(journal_rows)):
                    raise TaskCountProofUnavailable('task count journal gap')
                audit['journal_rows']=len(journal_rows)
                changed=list(dict.fromkeys(r[1] for r in journal_rows))
                if any(type(k) is not str for k in changed):raise TaskCountProofUnavailable('invalid journal task ID')
                selected={}
                # A small IN list alone does not bound the physical work:
                # SQLite may select active/status and walk millions of rows.
                # Require the existing primary key verified in this snapshot;
                # no source index, writer hook or checkpoint format is added.
                quoted_key_index='"'+task_key_index.replace('"','""')+'"'
                for start in range(0,len(changed),1000):
                    keys=changed[start:start+1000]
                    query='SELECT task_id,endpoint,plan_token,rows FROM main.tasks INDEXED BY '+quoted_key_index+' WHERE task_id IN ('+','.join('?' for _ in keys)+") AND active=1 AND status='success'"
                    if start==0:
                        audit['source_lookup_index']=task_key_index
                        audit['source_lookup_plan']=[r[3] for r in connection.execute('EXPLAIN QUERY PLAN '+query,keys)]
                    for record in connection.execute(query,keys):
                        key,value=_contribution(record);selected[key]=value
                audit['source_lookup_returned_rows']=len(selected)
                task_proof=ProofMap(private,'openbb.tasks',root=head['tasks'][0],size=head['tasks'][1],route=route)
                audit['state']='incremental' if changed else 'unchanged'
            audit['source_rows_queried']=len(changed)
            delta=defaultdict(lambda:[0,0,0]);task_updates={};group_keys={}
            if audit['state']=='initialized_baseline':
                batch=[];total=0;common_payloads={}
                for record in connection.execute("SELECT task_id,endpoint,plan_token,rows FROM main.tasks WHERE active=1 AND status='success'"):
                    key,value=_contribution(record)
                    _group_changes(delta,value,1,group_keys)
                    common=tuple(value)
                    if value[2] in (0,None) and common in common_payloads:
                        body,digest=common_payloads[common]
                    else:
                        body=_encode(value);digest=_sha(body)
                        if value[2] in (0,None):common_payloads[common]=(body,digest)
                    batch.append((_route(key)[:MIN_DEPTH],key,body,digest))
                    total+=1
                    if len(batch)>=1000:
                        private.executemany('INSERT INTO contributions VALUES(?,?,?,?)',batch);batch=[]
                if batch:private.executemany('INSERT INTO contributions VALUES(?,?,?,?)',batch)
                task_proof.seed_sorted(private.execute('SELECT task_id,sha256 FROM contributions ORDER BY bucket,task_id'))
                audit['source_rows_queried']=total
            for key in changed:
                old=_checked_row(private,'contributions',key,task_proof,layout)
                new=selected.get(key)
                if old==new:continue
                _group_changes(delta,old,-1,group_keys);_group_changes(delta,new,1,group_keys)
                if new is None:
                    if layout==1:private.execute('DELETE FROM contributions WHERE task_id=?',(key,))
                    else:private.execute('DELETE FROM contributions WHERE bucket=? AND task_id=?',(task_proof._address(key)[:MIN_DEPTH],key))
                    task_updates[key]=None
                else:
                    body=_encode(new);digest=_sha(body)
                    if layout==1:
                        private.execute('INSERT INTO contributions VALUES(?,?,?) ON CONFLICT(task_id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(key,body,digest))
                    else:
                        private.execute('INSERT INTO contributions VALUES(?,?,?,?) ON CONFLICT(bucket,task_id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',
                                        (task_proof._address(key)[:MIN_DEPTH],key,body,digest))
                    task_updates[key]=digest
            task_proof.update(task_updates)
            group_proofs={};group_updates=defaultdict(dict)
            for (scope,key),change in delta.items():
                if not any(change):continue
                if scope not in group_proofs:
                    old=head['groups'].get(scope)
                    group_proofs[scope]=ProofMap(private,'openbb.groups:'+scope,**({'root':old[0],'size':old[1]} if old else {}))
                proof=group_proofs[scope];expected=proof.get_many([key])[key]
                row=private.execute('SELECT body,sha256 FROM aggregates WHERE scope=? AND endpoint=?',(scope,key)).fetchone()
                if (row is None)!=(expected is None) or row is not None and (row[1]!=expected or _sha(row[0])!=expected):
                    raise TaskCountProofUnavailable('task aggregate missing or corrupt')
                value=private_json.loads(row[0]) if row else [0,0,0]
                value=[a+b for a,b in zip(value,change,strict=True)]
                if value[0]<0 or not 0<=value[1]<=value[0] or value[2]<0 or value[0]==0 and any(value):
                    raise TaskCountProofUnavailable('invalid task aggregate delta')
                if not value[0]:
                    private.execute('DELETE FROM aggregates WHERE scope=? AND endpoint=?',(scope,key));group_updates[scope][key]=None
                else:
                    body=_encode(value);digest=_sha(body)
                    private.execute('INSERT INTO aggregates VALUES(?,?,?,?) ON CONFLICT(scope,endpoint) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(scope,key,body,digest));group_updates[scope][key]=digest
            for scope,changes in group_updates.items():
                proof=group_proofs[scope];proof.update(changes)
                head['groups'][scope]=[proof.root,proof.size]
            head.update(cutoff=cutoff,tasks=[task_proof.root,task_proof.size])
            current=head['groups'].get(requested)
            proof=group_proofs.get(requested)
            if proof is None:proof=ProofMap(private,'openbb.groups:'+requested,**({'root':current[0],'size':current[1]} if current else {}))
            values=private.execute('SELECT endpoint,body,sha256 FROM aggregates WHERE scope=?',(requested,)).fetchall()
            if len(values)!=proof.size:raise TaskCountProofUnavailable('task aggregate membership corrupt')
            expected=proof.get_many([r[0] for r in values]);result=[]
            for key,body,digest in values:
                if digest!=expected[key] or _sha(body)!=digest:raise TaskCountProofUnavailable('task aggregate digest corrupt')
                files,known,total=private_json.loads(body)
                result.append((json.loads(key),files,total if known else None))
            result.sort(key=lambda r:(r[0] is not None,r[0] or ''))
            body=_encode(head)
            if row is None or fresh or audit['state']!='unchanged':
                private.execute('INSERT INTO head VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(body,_sha(body)))
            audit.update(cutoff_seq=cutoff,successful_tasks=task_proof.size,private_path=str(path),task_proof=dict(task_proof.metrics))
        connection.rollback();source_transaction=False
        timeout=connection.execute('PRAGMA busy_timeout').fetchone()[0]
        try:
            prior=_cursor(connection)
            if prior['cutoff_seq']<cutoff:
                connection.execute('PRAGMA busy_timeout=0')
                with connection:
                    connection.execute('BEGIN IMMEDIATE')
                    prior=_cursor(connection)
                    _write_cursor(connection,max(cutoff,prior['cutoff_seq']),marker[:2])
                    journal.prune_source_journal(connection)
            audit['cursor_acknowledged']=True
        except sqlite3.OperationalError:
            audit['cursor_acknowledged']=False
        finally:connection.execute(f'PRAGMA busy_timeout={int(timeout)}')
        if any(value is not None and value>2**63-1 for _,_,value in result):
            raise sqlite3.OperationalError('integer overflow')
        return result
    except (ProofError,ValueError,TypeError,KeyError) as error:
        raise TaskCountProofUnavailable(str(error)) from error
    finally:
        if source_transaction:connection.rollback()
        if private is not None:private.close()
