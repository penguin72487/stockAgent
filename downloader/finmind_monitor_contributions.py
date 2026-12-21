"""Canonical FinMind task contributions and exact incremental monitor facts.

Only relevant task mutations enter the same-transaction journal. A linked
random token also binds the encoded task key and detects pruning/fork gaps.
First enrollment reads the selected positive complete cohort; normal updates
read changed PKs. A changed physical source needs an explicit handoff proof.
"""
from __future__ import annotations

from collections import Counter,defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from uuid import uuid4

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,install as install_map,address
from stockagent.live.incremental_ordered_counts import OrderedCounts,install as install_ordered
from stockagent.live.source_event_scopes import MEMBER

POLICY='finmind-monitor-contributions-v2'
EVENTS='finmind_monitor_events_v1'
META='finmind_monitor_meta_v1'
CONSUMERS='finmind_monitor_consumers_v1'
_FIELDS=('dataset','data_id','partition','state','rows','first_data_date','last_data_date','receipt_path')
_TASK_READ_BATCH=256
FINMIND_QUEUE_OWNERS=('sponsor','complement')


class QueueProofUnavailable(ValueError):pass


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def _normal(sql):return ' '.join(sql.replace('IF NOT EXISTS ','').split())
def _identity(path):
    info=Path(path).stat();return [info.st_dev,info.st_ino]


def open_queue_snapshot(path, *, timeout=0.):
    """Start a real WAL reader; SQLite may only discover missing SHM on first SQL."""
    source=sqlite3.connect(Path(path).absolute().as_uri()+'?mode=ro',uri=True,timeout=timeout)
    try:
        source.execute('PRAGMA query_only=ON')
        source.execute('BEGIN')
        source.execute('PRAGMA schema_version').fetchone()
        return source
    except BaseException:
        source.close()
        raise


class FinMindQueueCoordination:
    """Short, transaction-free sidecar pins in the existing writable actor.

    No task rows or ACKs are written. The sandboxed reader starts its own
    transactional snapshot; this handle only keeps SQLite's WAL/SHM available
    between the actor response and that connection.
    """
    _PIN_SECONDS=10.

    def __init__(self,root):
        self.root=Path(root)
        self.pins={}

    def expire(self, *, now=None):
        now=time.monotonic() if now is None else now
        for owner,(deadline,_,source) in tuple(self.pins.items()):
            if deadline<=now:
                source.close()
                self.pins.pop(owner)
        return min((max(0.,deadline-now) for deadline,_,_ in self.pins.values()),default=30.)

    def prime(self,owner):
        if owner not in FINMIND_QUEUE_OWNERS:
            raise QueueProofUnavailable('unknown FinMind queue owner')
        path=self.root/'data_finmind'/owner/'queue.sqlite3'
        before=_identity(path)
        now=time.monotonic()
        self.expire(now=now)
        previous=self.pins.get(owner)
        if previous is not None:
            if previous[1]==before:
                self.pins[owner]=(now+self._PIN_SECONDS,before,previous[2])
                return before
            previous[2].close()
            self.pins.pop(owner)
        source=open_queue_snapshot(path)
        try:
            source.execute('ROLLBACK')  # Never hold a reader transaction for the lease.
            if _identity(path)!=before:
                raise QueueProofUnavailable('FinMind queue changed while opening WAL coordination')
        except BaseException:
            source.close()
            raise
        self.pins[owner]=(time.monotonic()+self._PIN_SECONDS,before,source)
        return before

    def close(self):
        self.expire(now=float('inf'))


def queue_snapshot_with_coordination(path, expected, prime=None):
    try:
        return open_queue_snapshot(path,timeout=1.)
    except sqlite3.OperationalError as error:
        # Do not retry schema/data corruption, ordinary SQLITE_BUSY, or a
        # missing/replaced main database as if it were only a missing WAL.
        code=getattr(error,'sqlite_errorcode',0)
        if prime is None or code&255 not in (sqlite3.SQLITE_CANTOPEN,sqlite3.SQLITE_READONLY):
            raise
        if _identity(path)!=expected or prime()!=expected or _identity(path)!=expected:
            raise QueueProofUnavailable('FinMind WAL coordination differs from source identity') from error
        return open_queue_snapshot(path,timeout=1.)
def _count_digest(n):return _sha(_encode(n)) if n else None


def _legacy_append(prefix,when=None):
    key='json_array('+','.join(prefix+'.'+name for name in ('dataset','data_id','partition'))+')'
    values=(f'SELECT {key},(SELECT token FROM {META} WHERE id=1),hex(randomblob(16))||\':\'||{key} WHERE {when}' if when else
            f'VALUES({key},(SELECT token FROM {META} WHERE id=1),hex(randomblob(16))||\':\'||{key})')
    return f'''INSERT INTO {EVENTS}(task_key,previous,token)
        {values};
        UPDATE {META} SET seq=last_insert_rowid(),token=(SELECT token FROM {EVENTS} WHERE seq=last_insert_rowid()) WHERE id=1 AND changes()>0;'''


_RELEVANT="({p}.state='complete' AND {p}.rows>0)"
_CHANGED=' OR '.join('OLD.'+name+' IS NOT NEW.'+name for name in _FIELDS)
LEGACY_TRIGGERS={
    'finmind_monitor_insert_v1':f'''CREATE TRIGGER finmind_monitor_insert_v1 AFTER INSERT ON tasks
        WHEN {_RELEVANT.format(p='NEW')} BEGIN {_legacy_append('NEW')} END''',
    'finmind_monitor_delete_v1':f'''CREATE TRIGGER finmind_monitor_delete_v1 AFTER DELETE ON tasks
        WHEN {_RELEVANT.format(p='OLD')} BEGIN {_legacy_append('OLD')} END''',
    'finmind_monitor_update_v1':f'''CREATE TRIGGER finmind_monitor_update_v1 AFTER UPDATE OF {','.join(_FIELDS)} ON tasks
        WHEN ({_RELEVANT.format(p='OLD')} OR {_RELEVANT.format(p='NEW')}) AND ({_CHANGED})
        BEGIN {_legacy_append('OLD')} {_legacy_append('NEW',when=' OR '.join('OLD.'+name+' IS NOT NEW.'+name for name in _FIELDS[:3]))} END''',
}


def _append(prefix):
    key='json_array('+','.join(prefix+'.'+name for name in _FIELDS[:3])+')'
    # A constant-row coroutine evaluates the bound key once. Each appended
    # event still advances the same random-token chain inside this transaction.
    return f'''INSERT INTO {EVENTS}(task_key,previous,token)
        SELECT task_key,(SELECT token FROM {META} WHERE id=1),hex(randomblob(16))||':'||task_key
        FROM (SELECT {key} AS task_key);
        UPDATE {META} SET seq=last_insert_rowid(),token=(SELECT token FROM {EVENTS} WHERE seq=last_insert_rowid()) WHERE id=1;'''


_PK_CHANGED=' OR '.join('OLD.'+name+' IS NOT NEW.'+name for name in _FIELDS[:3])
TRIGGERS={
    'finmind_monitor_insert_v1':f'''CREATE TRIGGER finmind_monitor_insert_v1 AFTER INSERT ON tasks
        WHEN {_RELEVANT.format(p='NEW')} BEGIN {_append('NEW')} END''',
    'finmind_monitor_delete_v1':f'''CREATE TRIGGER finmind_monitor_delete_v1 AFTER DELETE ON tasks
        WHEN {_RELEVANT.format(p='OLD')} BEGIN {_append('OLD')} END''',
    'finmind_monitor_update_v1':f'''CREATE TRIGGER finmind_monitor_update_v1 AFTER UPDATE OF {','.join(_FIELDS)} ON tasks
        WHEN ({_RELEVANT.format(p='OLD')} OR {_RELEVANT.format(p='NEW')}) AND ({_CHANGED}) AND NOT ({_PK_CHANGED})
        BEGIN {_append('OLD')} END''',
    'finmind_monitor_move_v3':f'''CREATE TRIGGER finmind_monitor_move_v3 AFTER UPDATE OF {','.join(_FIELDS[:3])} ON tasks
        WHEN ({_RELEVANT.format(p='OLD')} OR {_RELEVANT.format(p='NEW')}) AND ({_PK_CHANGED})
        BEGIN {_append('OLD')} {_append('NEW')} END''',
}


def _capture_version(catalog):
    hooks={name:_normal(row[2]) for name,row in catalog.items() if row[:2]==['trigger','tasks']}
    if hooks=={name:_normal(sql) for name,sql in TRIGGERS.items()}:return 3
    if hooks=={name:_normal(sql) for name,sql in LEGACY_TRIGGERS.items()}:return 2
    return None


def _task_contract(c):
    columns={row[1]:row for row in c.execute('PRAGMA table_xinfo(tasks)')}
    if not set(_FIELDS)<=columns.keys():raise QueueProofUnavailable('missing FinMind task fields')
    if any(columns[name][6]!=0 for name in _FIELDS):raise QueueProofUnavailable('generated FinMind contribution field')
    if sorted((row[5],name) for name,row in columns.items() if row[5])!=list(enumerate(_FIELDS[:3],1)):
        raise QueueProofUnavailable('unknown FinMind task PK')
    if any(columns[name][2].upper() not in (('INTEGER','INT','BIGINT') if name=='rows' else ('TEXT',)) for name in _FIELDS):
        raise QueueProofUnavailable('unknown FinMind task affinity')
    sql=c.execute("SELECT sql FROM sqlite_schema WHERE type='table' AND name='tasks'").fetchone()[0]
    if re.search(r'\bREFERENCES\b',sql,re.I) or any(v.upper()!='BINARY' for v in re.findall(r'\bCOLLATE\s+(\w+)',sql,re.I)):
        raise QueueProofUnavailable('unknown FinMind task relations or collation')
    for row in c.execute('PRAGMA index_list(tasks)'):
        if row[2] and row[3]!='pk':raise QueueProofUnavailable('FinMind replacement has another unique key')
    unknown=[name for name, in c.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name='tasks'") if name not in TRIGGERS]
    if unknown:raise QueueProofUnavailable('unknown FinMind task trigger')
    return _sha(_encode([[name,*columns[name][2:]] for name in _FIELDS]))


def install_journal(c):
    """Source-owner migration; a damaged existing hook never reinstalls silently."""
    _task_contract(c)
    existing=c.execute('SELECT 1 FROM sqlite_schema WHERE type=\'table\' AND name=?',(META,)).fetchone()
    if existing:
        _source_state(c);return
    if not c.in_transaction:c.execute('BEGIN IMMEDIATE')
    c.execute(f'CREATE TABLE {META}(id INTEGER PRIMARY KEY,epoch TEXT NOT NULL,seq INTEGER NOT NULL,token TEXT NOT NULL)')
    c.execute(f'CREATE TABLE {EVENTS}(seq INTEGER PRIMARY KEY AUTOINCREMENT,task_key TEXT NOT NULL,previous TEXT NOT NULL,token TEXT NOT NULL)')
    c.execute(f'CREATE TABLE {CONSUMERS}(name TEXT PRIMARY KEY,epoch TEXT NOT NULL,seq INTEGER NOT NULL,token TEXT NOT NULL) WITHOUT ROWID')
    epoch=uuid4().hex;c.execute(f'INSERT INTO {META} VALUES(1,?,0,?)',(epoch,_sha(epoch.encode())))
    for sql in TRIGGERS.values():c.execute(sql)


def upgrade_journal(c):
    """Explicit exact v2->v3 handoff; compatible readers must precede it.

    Source epoch, cursor, token, task values and event rows remain unchanged.
    The source owner controls its idle boundary and this transaction's commit.
    """
    if not c.in_transaction:c.execute('BEGIN IMMEDIATE')
    before=_source_state(c)
    if before['capture_version']==3:return dict(changed=False,task_rows_written=0,schema_cookie_delta=0)
    for name in LEGACY_TRIGGERS:c.execute('DROP TRIGGER '+name)
    for sql in TRIGGERS.values():c.execute(sql)
    after=_source_state(c)
    if not _schema_continuous(before,after):raise QueueProofUnavailable('capture migration schema continuity lost')
    if any(before[key]!=after[key] for key in ('epoch','cutoff','token','contract')):
        raise QueueProofUnavailable('capture migration changed the source cursor')
    return dict(changed=True,task_rows_written=0,schema_cookie_delta=after['schema_version']-before['schema_version'])


def _source_state(c):
    contract=_task_contract(c)
    hooks={name:[kind,table,sql] for kind,name,table,sql in c.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE type='trigger' AND tbl_name='tasks'")}
    version=_capture_version(hooks)
    if version is None:raise QueueProofUnavailable('FinMind journal hook changed')
    row=c.execute(f'SELECT epoch,seq,token FROM {META} WHERE id=1').fetchone()
    if row is None or type(row[0]) is not str or type(row[1]) is not int or row[1]<0 or type(row[2]) is not str:
        raise QueueProofUnavailable('FinMind journal checkpoint corrupt')
    if not re.fullmatch('[0-9a-f]{32}',row[0]):raise QueueProofUnavailable('FinMind journal epoch corrupt')
    sequence=c.execute('SELECT seq FROM sqlite_sequence WHERE name=?',(EVENTS,)).fetchone()
    if (sequence[0] if sequence else 0)!=row[1]:raise QueueProofUnavailable('FinMind source journal watermark differs')
    if row[1]==0 and row[2]!=_sha(row[0].encode()):raise QueueProofUnavailable('FinMind initial journal token corrupt')
    catalog={name:[kind,table,sql] for kind,name,table,sql in c.execute(
        'SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE sql IS NOT NULL')}
    return dict(epoch=row[0],cutoff=row[1],token=row[2],contract=contract,
                schema_version=c.execute('PRAGMA schema_version').fetchone()[0],catalog=catalog,capture_version=version)


def _schema_continuous(previous,current):
    if previous['schema_version']==current['schema_version']:return True
    before,after=previous['catalog'],current['catalog'];possibilities={0}
    capture_upgrade=_capture_version(before)==2 and _capture_version(after)==3
    for key in before.keys()|after.keys():
        a,b=before.get(key),after.get(key)
        if a==b:continue
        value=b or a;kind,table=value[:2]
        if kind=='index':costs={2} if a and b else {1}
        elif kind=='trigger' and table=='tasks' and capture_upgrade:costs={2} if a and b else {1}
        elif kind=='table' and table not in ('tasks',META,EVENTS,CONSUMERS):costs={1,2} if a and b else {1}
        else:return False
        possibilities={n+cost for n in possibilities for cost in costs}
    return current['schema_version']-previous['schema_version'] in possibilities


def _install_private(c):
    install_map(c);install_ordered(c)
    for sql in (
        'CREATE TABLE IF NOT EXISTS fm_monitor_heads(provider TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID',
        'CREATE TABLE IF NOT EXISTS fm_monitor_tasks(provider TEXT,key TEXT,dataset TEXT,body BLOB,sha256 TEXT,PRIMARY KEY(provider,key)) WITHOUT ROWID',
        'CREATE TABLE IF NOT EXISTS fm_monitor_groups(provider TEXT,dataset TEXT,body BLOB,sha256 TEXT,PRIMARY KEY(provider,dataset)) WITHOUT ROWID',
        'CREATE TABLE IF NOT EXISTS fm_monitor_receipts(provider TEXT,dataset TEXT,path TEXT,n INTEGER,PRIMARY KEY(provider,dataset,path)) WITHOUT ROWID',
        'CREATE INDEX IF NOT EXISTS fm_monitor_receipt_path ON fm_monitor_receipts(provider,path,dataset)',
        'CREATE TABLE IF NOT EXISTS fm_monitor_wanted(provider TEXT,path TEXT,n INTEGER,PRIMARY KEY(provider,path)) WITHOUT ROWID',
        'CREATE TABLE IF NOT EXISTS fm_monitor_outbox(provider TEXT,kind TEXT,path TEXT,present INTEGER,PRIMARY KEY(provider,kind,path)) WITHOUT ROWID'):
        c.execute(sql)


class QueueContributions:
    def __init__(self,connection,provider,path,*,allowed,daily,root):
        if provider not in ('sponsor','complement'):raise QueueProofUnavailable('unknown FinMind provider owner')
        self.connection,self.provider,self.path=connection,provider,Path(path)
        self.allowed,self.daily=set(allowed),set(daily);self.root=Path(root).absolute();self.base=self.root/'data_finmind'/provider
        self.policy=_sha(_encode([POLICY,sorted(self.allowed),sorted(self.daily)]))
        _install_private(connection)
        row=connection.execute('SELECT body,sha256 FROM fm_monitor_heads WHERE provider=?',(provider,)).fetchone()
        if row:
            if _sha(_encode(provider)+row[0])!=row[1]:raise QueueProofUnavailable('FinMind private checkpoint corrupt')
            self.head=private_json.loads(row[0])
            if self.head['policy']!=self.policy:raise QueueProofUnavailable('FinMind monitor policy requires enrollment')
        else:self.head=dict(policy=self.policy,source=None,tasks=[None,0],groups=[None,0],wanted=[None,0],declared=[None,0])
        self.tasks=self._map('finmind.tasks:'+provider,self.head['tasks'],route='digest_or_sha256')
        self.groups=self._map('finmind.groups:'+provider,self.head['groups'])
        self.wanted=self._map('finmind.wanted:'+provider,self.head['wanted'])
        self.declared=self._map('source.declared:aux:finmind:'+provider+':receipts',self.head['declared'])
        self.metrics=dict(source_rows_read=0,journal_rows=0,private_rows_read=0,groups_changed=0)
        self.changed_groups={};self.cold=self.head['source'] is None
        self.bootstrap_started=None;self.bootstrap_total=None;self.progress_at=0.

    def _progress(self,phase,*,force=False):
        if self.bootstrap_started is None:return
        now=time.monotonic()
        if not force and now-self.progress_at<2.:return
        self.progress_at=now;elapsed=now-self.bootstrap_started;n=self.metrics['source_rows_read']
        # Operational telemetry is independent of cache publication. In
        # particular, prepared_uncommitted never means the bar cache committed.
        value=dict(provider=self.provider,pid=os.getpid(),observed_at_ns=time.time_ns(),phase=phase,
                   source_tasks=self.bootstrap_total,processed_tasks=n,elapsed_seconds=elapsed,
                   task_read_eta_seconds=(self.bootstrap_total-n)*elapsed/n if phase=='reading_tasks' and n else None,
                   publication_complete=False)
        try:
            from downloader.artifact_io import atomic_write_bytes
            path=self.root/'artifacts/live/data_monitor'/('finmind_monitor_bootstrap_'+self.provider+'.json')
            path.parent.mkdir(parents=True,exist_ok=True);atomic_write_bytes(path,_encode(value)+b'\n')
        except OSError:self.metrics['progress_unavailable']=True

    def _map(self,name,pair,**kwargs):return ProofMap(self.connection,name,root=pair[0],size=pair[1],storage='zlib',**kwargs)
    def _group(self,dataset):
        row=self.connection.execute('SELECT body,sha256 FROM fm_monitor_groups WHERE provider=? AND dataset=?',(self.provider,dataset)).fetchone()
        expected=self.groups.get_many([dataset])[dataset]
        if row is None:
            if expected is not None:raise QueueProofUnavailable('FinMind group missing')
            return dict(rows=0,files=0,multi=0,bad_receipts=0,first=None,last=None,receipts=[None,0])
        if _sha(_encode([self.provider,dataset])+row[0])!=row[1] or row[1]!=expected:raise QueueProofUnavailable('FinMind group proof differs')
        return private_json.loads(row[0])

    def _receipt(self,value):
        if type(value) is not str or not value or '\x00' in value or os.path.isabs(value) or '..' in value.split('/'):return None
        path=os.path.normpath(os.path.join(str(self.base),value))
        return path if path.startswith(str(self.base)+os.sep) else None

    def _value(self,row):
        if row is None or row[0] not in self.allowed or row[3]!='complete':return None
        if type(row[4]) is not int:raise QueueProofUnavailable('unqualified FinMind row count')
        if row[4]<=0:return None
        if any(type(row[i]) is not str for i in (0,1,2,3)) or type(row[4]) is not int:
            raise QueueProofUnavailable('unqualified FinMind task value type')
        if any(value is not None and type(value) is not str for value in row[5:]):raise QueueProofUnavailable('unqualified FinMind receipt/date type')
        return [row[4],row[5],row[6],self._receipt(row[7]) if row[0] in self.daily else None]

    def _apply(self,rows,keys,*,initial=False):
        c=self.connection;provider=self.provider;updates={};aggregate=defaultdict(lambda:dict(rows=0,files=0,multi=0,bad_receipts=0,first=Counter(),last=Counter(),receipts=Counter()))
        # Journal order is chronological, but these tables are clustered by
        # provider/key. Visit each affected neighborhood together, rather than
        # randomly dirtying the same pages throughout a large backlog.
        ordered=sorted(keys)
        expected=self.tasks.get_many(ordered) if not initial else dict.fromkeys(ordered)
        prefixes={}
        for key,record in self._private_task_rows(ordered, initial=initial):
            pk=keys[key]
            old=None
            if not initial:
                old=private_json.loads(record[1]) if record else None
                if (record is not None and record[2]!=expected[key] or
                        (_sha(_encode([record[0],old])) if record else None)!=expected[key]):
                    raise QueueProofUnavailable('FinMind old contribution corrupt')
                if record:
                    if record[0]!=pk[0]:raise QueueProofUnavailable('FinMind task key binding differs')
                    self.metrics['private_rows_read']+=1
            new=self._value(rows.get(key))
            body=_encode(new) if new is not None else None
            if body is None:
                digest=None
            else:
                dataset=pk[0]
                if dataset not in prefixes:
                    prefixes[dataset]=b'['+_encode(dataset)+b','
                digest=_sha(prefixes[dataset]+body+b']')
            if digest==expected[key]:continue
            for value,sign in ((old,-1),(new,1)):
                if value is None:continue
                group=aggregate[pk[0]];n,first,last,receipt=value
                group['rows']+=sign*n;group['files']+=sign;group['multi']+=sign*int(first is None or last is None or first!=last)
                if first is not None:group['first'][first]+=sign
                if last is not None:group['last'][last]+=sign
                if pk[0] in self.daily:
                    if receipt is None:group['bad_receipts']+=sign
                    else:group['receipts'][receipt]+=sign
            if new is None:c.execute('DELETE FROM fm_monitor_tasks WHERE provider=? AND key=?',(provider,key))
            else:c.execute('INSERT INTO fm_monitor_tasks VALUES(?,?,?,?,?) ON CONFLICT(provider,key) DO UPDATE SET dataset=excluded.dataset,body=excluded.body,sha256=excluded.sha256',
                           (provider,key,pk[0],body,digest))
            updates[key]=digest
        if not initial:self.tasks.update(updates)
        wanted_delta=Counter()
        for dataset,delta in aggregate.items():
            # A row-count-only batch cancels every old/new receipt reference.
            # Authenticate changed references only; the retained root still
            # binds all unchanged members, as on every other no-op delta.
            delta['receipts']={path:n for path,n in delta['receipts'].items() if n}
            old=self._group(dataset);current=dict(old);trees={}
            for kind in ('first','last'):
                trees[kind]=OrderedCounts(c,'finmind.'+kind+':'+provider+':'+dataset,root=old[kind])
                trees[kind].add_many(delta[kind]);current[kind]=trees[kind].root
            receipts=self._map('finmind.receipts:'+provider+':'+dataset,old['receipts'])
            expected_receipts=receipts.get_many(delta['receipts']);receipt_updates={}
            before_active=dataset in self.daily and old['multi']>0
            for path,change in delta['receipts'].items():
                if not change:continue
                row=c.execute('SELECT n FROM fm_monitor_receipts WHERE provider=? AND dataset=? AND path=?',(provider,dataset,path)).fetchone()
                prior=row[0] if row else 0
                if _count_digest(prior)!=expected_receipts[path]:raise QueueProofUnavailable('FinMind receipt references corrupt')
                n=prior+change
                if n<0:raise QueueProofUnavailable('negative FinMind receipt references')
                if n:c.execute('INSERT INTO fm_monitor_receipts VALUES(?,?,?,?) ON CONFLICT(provider,dataset,path) DO UPDATE SET n=excluded.n',(provider,dataset,path,n))
                else:c.execute('DELETE FROM fm_monitor_receipts WHERE provider=? AND dataset=? AND path=?',(provider,dataset,path))
                receipt_updates[path]=_count_digest(n)
                if before_active:wanted_delta[path]+=change
            receipts.update(receipt_updates);current['receipts']=[receipts.root,receipts.size]
            for name in ('rows','files','multi','bad_receipts'):current[name]+=delta[name]
            if min(current[k] for k in ('files','multi','bad_receipts'))<0:raise QueueProofUnavailable('negative FinMind aggregate')
            after_active=dataset in self.daily and current['multi']>0
            if before_active!=after_active:
                all_refs=c.execute('SELECT path,n FROM fm_monitor_receipts WHERE provider=? AND dataset=?',(provider,dataset)).fetchall()
                # Authenticate this affected group's activation/deactivation,
                # including the absence of unselected extra receipt names.
                if len(all_refs)!=receipts.size:raise QueueProofUnavailable('FinMind receipt membership lost')
                expected_all=receipts.get_many([p for p,_ in all_refs])
                for path,n in all_refs:
                    if _count_digest(n)!=expected_all[path]:raise QueueProofUnavailable('FinMind receipt membership differs')
                    wanted_delta[path]+=n if after_active else -n
            body=_encode(current);digest=_sha(_encode([provider,dataset])+body)
            c.execute('INSERT INTO fm_monitor_groups VALUES(?,?,?,?) ON CONFLICT(provider,dataset) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(provider,dataset,body,digest))
            self.groups.update({dataset:digest});self.changed_groups[dataset]=(old,current,delta['receipts'])
            self.metrics['groups_changed']+=1
        self._wanted(wanted_delta)

    def _private_task_rows(self, keys, *, initial):
        if initial:
            yield from ((key,None) for key in keys)
            return
        for start in range(0,len(keys),_TASK_READ_BATCH):
            batch=keys[start:start+_TASK_READ_BATCH]
            matches={key:(dataset,body,digest) for key,dataset,body,digest in self.connection.execute(
                'SELECT key,dataset,body,sha256 FROM fm_monitor_tasks WHERE provider=? AND key IN ('
                + ','.join('?' for _ in batch) + ')', (self.provider,*batch),
            )}
            yield from ((key,matches.get(key)) for key in batch)

    def _wanted(self,deltas):
        deltas={path:n for path,n in deltas.items() if n}
        c=self.connection;expected=self.wanted.get_many(deltas);counts={};members={}
        for path,delta in deltas.items():
            if not delta:continue
            row=c.execute('SELECT n FROM fm_monitor_wanted WHERE provider=? AND path=?',(self.provider,path)).fetchone();old=row[0] if row else 0
            if _count_digest(old)!=expected[path]:raise QueueProofUnavailable('FinMind wanted member corrupt')
            n=old+delta
            if n<0:raise QueueProofUnavailable('negative FinMind wanted receipt count')
            if n:c.execute('INSERT INTO fm_monitor_wanted VALUES(?,?,?) ON CONFLICT(provider,path) DO UPDATE SET n=excluded.n',(self.provider,path,n))
            else:c.execute('DELETE FROM fm_monitor_wanted WHERE provider=? AND path=?',(self.provider,path))
            counts[path]=_count_digest(n)
            if bool(old)!=bool(n):
                members[path]=MEMBER if n else None
                c.execute("INSERT INTO fm_monitor_outbox VALUES(?,'receipts',?,?) ON CONFLICT(provider,kind,path) DO UPDATE SET present=excluded.present",(self.provider,path,int(bool(n))))
        self.wanted.update(counts);self.declared.update(members)

    def _bootstrap(self,source,names):
        """Enroll rows once, then build each proof node once.

        Growing a receipt map after every 2000-row input batch repeatedly
        encoded and rewrote the same collision buckets. Raw reference counts
        belong in the existing SQLite table during enrollment; authenticated
        maps are seeded once from those exact final counts. No source format,
        task/receipt values, root ABI or ordinary journal path changes.
        """
        c=self.connection;provider=self.provider
        for table in ('fm_monitor_tasks','fm_monitor_groups','fm_monitor_receipts','fm_monitor_wanted','fm_monitor_outbox'):
            if c.execute('SELECT 1 FROM '+table+' WHERE provider=? LIMIT 1',(provider,)).fetchone():
                raise QueueProofUnavailable('uncheckpointed task rows require explicit recovery')
        query='SELECT '+','.join(_FIELDS)+" FROM tasks WHERE state='complete' AND rows>0 AND dataset IN ("+','.join('?' for _ in names)+')'
        self.bootstrap_started=time.monotonic()
        self.bootstrap_total=source.execute('SELECT COUNT(*)'+query[query.index(' FROM tasks'):],names).fetchone()[0]
        self.metrics.update(bootstrap_source_tasks=self.bootstrap_total,bootstrap_strategy='bulk_rows_then_once_per_proof_node')
        self._progress('reading_tasks',force=True)
        aggregate={};prefixes={};cursor=source.execute(query,names)
        while batch:=cursor.fetchmany(2000):
            tasks=[];receipts=[]
            for row in batch:
                value=self._value(row)
                if value is None:raise QueueProofUnavailable('initial source cohort changed its selection')
                dataset=row[0];body=_encode(value)
                if dataset not in prefixes:prefixes[dataset]=b'['+_encode(dataset)+b','
                prefix=prefixes[dataset]
                key=_sha(_encode(list(row[:3])));digest=_sha(prefix+body+b']')
                tasks.append((provider,key,dataset,body,digest));self.metrics['source_rows_read']+=1
                if dataset not in aggregate:
                    aggregate[dataset]=dict(rows=0,files=0,multi=0,bad_receipts=0,first=Counter(),last=Counter())
                group=aggregate[dataset];n,first,last,receipt=value
                group['rows']+=n;group['files']+=1;group['multi']+=int(first is None or last is None or first!=last)
                if first is not None:group['first'][first]+=1
                if last is not None:group['last'][last]+=1
                if dataset in self.daily:
                    if receipt is None:group['bad_receipts']+=1
                    else:receipts.append((provider,dataset,receipt,1))
            c.executemany('INSERT INTO fm_monitor_tasks VALUES(?,?,?,?,?)',tasks)
            c.executemany('INSERT INTO fm_monitor_receipts VALUES(?,?,?,?) ON CONFLICT(provider,dataset,path) DO UPDATE SET n=fm_monitor_receipts.n+excluded.n',receipts)
            self._progress('reading_tasks')
        # All input rows and the journal cutoff belong to the captured source
        # snapshot. Local proof construction needs no further source reads;
        # release its WAL read mark before sorting/hashing the private ledger.
        source.execute('ROLLBACK')
        self._progress('seed_task_proof',force=True)
        self.tasks.seed_sorted(c.execute('SELECT key,sha256 FROM fm_monitor_tasks WHERE provider=? ORDER BY key',(provider,)))
        c.create_function('_finmind_bootstrap_route',1,address,deterministic=True)
        count_hashes={}
        def counted(rows):
            for key,n in rows:
                if n not in count_hashes:count_hashes[n]=_count_digest(n)
                yield key,count_hashes[n]
        active=[]
        for dataset,delta in aggregate.items():
            current={name:delta[name] for name in ('rows','files','multi','bad_receipts')}
            for kind in ('first','last'):
                tree=OrderedCounts(c,'finmind.'+kind+':'+provider+':'+dataset)
                tree.seed_sorted(sorted(delta[kind].items()));current[kind]=tree.root
            refs=self._map('finmind.receipts:'+provider+':'+dataset,[None,0])
            refs.seed_sorted(counted(c.execute('SELECT path,n FROM fm_monitor_receipts WHERE provider=? AND dataset=? ORDER BY _finmind_bootstrap_route(path)',(provider,dataset))))
            current['receipts']=[refs.root,refs.size]
            body=_encode(current);digest=_sha(_encode([provider,dataset])+body)
            c.execute('INSERT INTO fm_monitor_groups VALUES(?,?,?,?)',(provider,dataset,body,digest))
            self.changed_groups[dataset]=(dict(rows=0,files=0,multi=0,bad_receipts=0,first=None,last=None,receipts=[None,0]),current,{})
            if dataset in self.daily and current['multi']:active.append(dataset)
            self.metrics['groups_changed']+=1
        self.groups.seed_sorted(c.execute('SELECT dataset,sha256 FROM fm_monitor_groups WHERE provider=? ORDER BY _finmind_bootstrap_route(dataset)',(provider,)))
        for dataset in active:
            c.execute('INSERT INTO fm_monitor_wanted SELECT provider,path,n FROM fm_monitor_receipts WHERE provider=? AND dataset=? '
                      'ON CONFLICT(provider,path) DO UPDATE SET n=fm_monitor_wanted.n+excluded.n',(provider,dataset))
        self.wanted.seed_sorted(counted(c.execute('SELECT path,n FROM fm_monitor_wanted WHERE provider=? ORDER BY _finmind_bootstrap_route(path)',(provider,))))
        self.declared.seed_sorted((path,MEMBER) for path, in c.execute('SELECT path FROM fm_monitor_wanted WHERE provider=? ORDER BY _finmind_bootstrap_route(path)',(provider,)))
        c.execute("INSERT INTO fm_monitor_outbox SELECT provider,'receipts',path,1 FROM fm_monitor_wanted WHERE provider=?",(provider,))

    def _measure_complement_ack(self, source, state):
        """Read two indexed keys in the same WAL snapshot, never a second census.

        An absent, inconsistent or stale consumer is left to the original ACK
        validator. This hint only ever permits retention, never a delete.
        """
        if self.provider != 'complement':
            return
        self.metrics.pop('ack_pending_events', None)
        old = source.execute(f'SELECT epoch,seq,token FROM {CONSUMERS} WHERE name=?',
                             ('bar-dates-v1',)).fetchone()
        if not old or old[0] != state['epoch'] or type(old[1]) is not int or not 0 <= old[1] <= state['cutoff']:
            return
        pending = state['cutoff'] - old[1]
        if pending:
            first = source.execute(f'SELECT previous FROM {EVENTS} WHERE seq=?', (old[1] + 1,)).fetchone()
            if not first or first[0] != old[2]:
                return
        elif old[2] != state['token']:
            return
        self.metrics['ack_pending_events'] = pending

    def update(self, *, prime=None):
        before=_identity(self.path)
        source=queue_snapshot_with_coordination(self.path,before,prime)
        try:
            state=_source_state(source)
            self._measure_complement_ack(source,state)
            previous=self.head['source']
            if previous is not None:
                if previous['identity']!=before:raise QueueProofUnavailable('FinMind queue identity changed; explicit source handoff required')
                if previous['epoch']!=state['epoch'] or state['cutoff']<previous['cutoff']:raise QueueProofUnavailable('FinMind journal epoch/cursor differs')
                if previous['contract']!=state['contract'] or not _schema_continuous(previous,state):raise QueueProofUnavailable('FinMind journal schema continuity lost')
                keys={};expected=previous['cutoff']+1;token=previous['token']
                for seq,task_key,prior,current in source.execute(f'SELECT seq,task_key,previous,token FROM {EVENTS} WHERE seq>? AND seq<=? ORDER BY seq',(previous['cutoff'],state['cutoff'])):
                    prefix,separator,bound_key=current.partition(':')
                    if (seq!=expected or prior!=token or not separator or len(prefix)!=32
                            or any(ch not in '0123456789ABCDEF' for ch in prefix) or bound_key!=task_key):
                        raise QueueProofUnavailable('FinMind journal gap or key binding differs')
                    expected+=1;token=current;pk=private_json.loads(task_key)
                    if type(pk) is not list or len(pk)!=3 or any(type(v) is not str for v in pk):raise QueueProofUnavailable('FinMind journal key type differs')
                    keys[_sha(_encode(pk))]=pk;self.metrics['journal_rows']+=1
                if expected!=state['cutoff']+1 or token!=state['token']:raise QueueProofUnavailable('FinMind journal coverage lost')
                rows={}
                for key,pk in sorted(keys.items(),key=lambda pair:pair[1]):
                    row=source.execute('SELECT '+','.join(_FIELDS)+' FROM tasks WHERE dataset=? AND data_id=? AND partition=?',pk).fetchone()
                    if row is not None:self.metrics['source_rows_read']+=1;rows[key]=row
                source.execute('ROLLBACK')
                self._apply(rows,keys)
            else:
                self._bootstrap(source,sorted(self.allowed))
            if _identity(self.path)!=before:raise QueueProofUnavailable('FinMind queue replaced during snapshot')
            state['identity']=before
            self.head.update(source=state,tasks=[self.tasks.root,self.tasks.size],groups=[self.groups.root,self.groups.size],
                wanted=[self.wanted.root,self.wanted.size],declared=[self.declared.root,self.declared.size])
            body=_encode(self.head);self.connection.execute('INSERT INTO fm_monitor_heads VALUES(?,?,?) ON CONFLICT(provider) DO UPDATE SET body=excluded.body,sha256=excluded.sha256 WHERE fm_monitor_heads.sha256<>excluded.sha256',
                (self.provider,body,_sha(_encode(self.provider)+body)))
            facts=self.facts();self._progress('prepared_uncommitted',force=True);return facts
        finally:source.close()

    def acknowledge(self,name='bar-dates-v1'):
        """After the private cache commit, prune only the shared acknowledged prefix.

        A busy source owner keeps its journal; it never waits for the monitor.
        The durable private cursor makes a failed/unknown ACK harmless.
        """
        return acknowledge_queue(self.path,self.head['source'],name=name)

    def facts(self):
        names=[r[0] for r in self.connection.execute('SELECT dataset FROM fm_monitor_groups WHERE provider=?',(self.provider,))]
        if len(names)!=self.groups.size:raise QueueProofUnavailable('FinMind group coverage differs')
        result={}
        for name in names:
            value=self._group(name)
            if not value['files']:continue
            if not -(2**63)<=value['rows']<2**63:raise sqlite3.OperationalError('integer overflow')
            first=OrderedCounts(self.connection,'finmind.first:'+self.provider+':'+name,root=value['first'])
            last=OrderedCounts(self.connection,'finmind.last:'+self.provider+':'+name,root=value['last'])
            result[name]=dict(count=value['rows'],distinct_starts=first.size,earliest_date=first.minimum,latest_date=last.maximum,
                partitions=value['files'],multi_day_partitions=value['multi'])
        return result


def acknowledge_queue(path,expected,*,name='bar-dates-v1'):
    if (name!='bar-dates-v1' or type(expected) is not dict or type(expected.get('cutoff')) is not int
            or expected['cutoff']<0 or type(expected.get('epoch')) is not str or type(expected.get('token')) is not str):
        raise QueueProofUnavailable('invalid FinMind ACK request')
    try:
        with sqlite3.connect(Path(path).absolute().as_uri()+'?mode=rw',uri=True,timeout=0.) as c:
            c.execute('BEGIN IMMEDIATE');current=_source_state(c)
            if current['epoch']!=expected['epoch'] or current['cutoff']<expected['cutoff']:
                raise QueueProofUnavailable('FinMind ACK source epoch differs')
            if expected['cutoff']==current['cutoff']:
                if expected['token']!=current['token']:raise QueueProofUnavailable('FinMind ACK token differs')
            else:
                row=c.execute(f'SELECT previous FROM {EVENTS} WHERE seq=?',(expected['cutoff']+1,)).fetchone()
                if row is None or row[0]!=expected['token']:raise QueueProofUnavailable('FinMind ACK prefix unavailable')
            old=c.execute(f'SELECT epoch,seq,token FROM {CONSUMERS} WHERE name=?',(name,)).fetchone()
            if old and old[0]!=expected['epoch']:raise QueueProofUnavailable('FinMind ACK consumer epoch differs')
            if old and old[1]>expected['cutoff']:return {'state':'retained','reason':'newer consumer cursor'}
            c.execute(f'INSERT INTO {CONSUMERS} VALUES(?,?,?,?) ON CONFLICT(name) DO UPDATE SET epoch=excluded.epoch,seq=excluded.seq,token=excluded.token',
                      (name,expected['epoch'],expected['cutoff'],expected['token']))
            cutoff=c.execute(f'SELECT MIN(seq) FROM {CONSUMERS} WHERE epoch=?',(expected['epoch'],)).fetchone()[0]
            removed=c.execute(f'DELETE FROM {EVENTS} WHERE seq<=?',(cutoff,)).rowcount
            return {'state':'acknowledged','cutoff':cutoff,'pruned_events':removed}
    except (sqlite3.Error,QueueProofUnavailable,OSError) as error:
        return {'state':'retained','reason':str(error)}
