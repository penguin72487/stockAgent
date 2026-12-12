"""Exact segment contributions and observer-bound derivative audit worksets.

The canonical segment writer captures mutations in its SQLite transaction.
Only selected segment rows and affected aggregate/reference paths are read.
Declared file scopes cover derivative mutations independently of task SQL.
"""
from collections import Counter,defaultdict
import hashlib
import os
from pathlib import Path
import sqlite3

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,install as install_map,address
from stockagent.live.incremental_ordered_counts import OrderedCounts,install as install_ordered
from stockagent.live.source_event_scopes import MEMBER,synchronize_scope
from stockagent.live.source_event_index import SourceFrame


POLICY='openbb-segment-contributions-v1'
TABLE='l1_compaction_segments'
FIELDS=('segment_id','endpoint','output_path','source_files','source_rows','source_bytes','output_rows','output_bytes','schema_fingerprint','updated_at','status')
NUMBERS=FIELDS[3:8]
JOURNAL='l1_segment_changes_v1'
HEAD='l1_segment_facts_head_v1'


class SegmentProofUnavailable(RuntimeError):pass
def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def _normal(sql):return ' '.join(sql.replace('IF NOT EXISTS ','').split())


TRIGGERS={
    'l1_segment_insert_v1':f'''CREATE TRIGGER l1_segment_insert_v1 AFTER INSERT ON {TABLE}
        BEGIN INSERT INTO {JOURNAL}(segment_id) VALUES(NEW.segment_id); END''',
    'l1_segment_delete_v1':f'''CREATE TRIGGER l1_segment_delete_v1 AFTER DELETE ON {TABLE}
        BEGIN INSERT INTO {JOURNAL}(segment_id) VALUES(OLD.segment_id); END''',
    'l1_segment_update_v1':f'''CREATE TRIGGER l1_segment_update_v1 AFTER UPDATE ON {TABLE}
        WHEN {' OR '.join('OLD.'+n+' IS NOT NEW.'+n for n in FIELDS)}
        BEGIN INSERT INTO {JOURNAL}(segment_id) VALUES(OLD.segment_id);
        INSERT INTO {JOURNAL}(segment_id) SELECT NEW.segment_id WHERE NEW.segment_id IS NOT OLD.segment_id; END''',
}
for kind in ('INSERT','UPDATE'):
    name='l1_segment_path_'+kind.lower()+'_v1'
    TRIGGERS[name]=f'''CREATE TRIGGER {name} BEFORE {kind} ON {TABLE}
        WHEN EXISTS(SELECT 1 FROM {TABLE} WHERE output_path=NEW.output_path AND segment_id IS NOT NEW.segment_id)
        BEGIN SELECT RAISE(ABORT,'L1 segment path replacement requires explicit delete'); END'''


def install(connection):
    if connection.in_transaction:raise SegmentProofUnavailable('segment capture install requires its own transaction')
    with connection:
        connection.execute('BEGIN IMMEDIATE');cookie=connection.execute('PRAGMA schema_version').fetchone()[0]
        before=dict(connection.execute('SELECT name,sql FROM sqlite_schema'))
        established=HEAD in before
        if established:
            for name,sql in TRIGGERS.items():
                if name not in before or _normal(before[name])!=_normal(sql):raise SegmentProofUnavailable('segment capture hook changed')
        connection.execute(f'CREATE TABLE IF NOT EXISTS {JOURNAL}(seq INTEGER PRIMARY KEY AUTOINCREMENT,segment_id TEXT NOT NULL)')
        connection.execute(f'CREATE TABLE IF NOT EXISTS {HEAD}(id INTEGER PRIMARY KEY,body BLOB,sha256 TEXT)')
        for sql in (
            'CREATE TABLE IF NOT EXISTS l1_segment_facts_v1(segment_id TEXT PRIMARY KEY,body BLOB,sha256 TEXT,endpoint TEXT,path TEXT) WITHOUT ROWID',
            'CREATE UNIQUE INDEX IF NOT EXISTS l1_segment_fact_path_v1 ON l1_segment_facts_v1(path)',
            'CREATE INDEX IF NOT EXISTS l1_segment_fact_endpoint_v1 ON l1_segment_facts_v1(endpoint,segment_id)',
            'CREATE TABLE IF NOT EXISTS l1_segment_groups_v1(endpoint TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID',
            f'CREATE INDEX IF NOT EXISTS idx_l1_segment_status_endpoint_v1 ON {TABLE}(status,endpoint)',
            'CREATE TABLE IF NOT EXISTS l1_segment_audit_head_v1(id INTEGER PRIMARY KEY,body BLOB,sha256 TEXT)',
            'CREATE TABLE IF NOT EXISTS l1_segment_scope_outbox_v1(path TEXT PRIMARY KEY,present INTEGER) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS l1_segment_fact_dirty_v1(segment_id TEXT PRIMARY KEY) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS l1_segment_audit_pending_v1(segment_id TEXT PRIMARY KEY) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS l1_segment_logicalpaths_v1(path TEXT PRIMARY KEY,segment_id TEXT) WITHOUT ROWID',
            'CREATE INDEX IF NOT EXISTS l1_segment_logical_id_v1 ON l1_segment_logicalpaths_v1(segment_id,path)',
            'CREATE TABLE IF NOT EXISTS l1_segment_view_receipts_v1(segment_id TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID',
        ):connection.execute(sql)
        install_map(connection);install_ordered(connection)
        if not established:
            for name,sql in TRIGGERS.items():
                if name in before and _normal(before[name])!=_normal(sql):raise SegmentProofUnavailable('segment capture name collision')
                if name not in before:connection.execute(sql)
        after=dict(connection.execute('SELECT name,sql FROM sqlite_schema'))
        if any(after.get(name)!=sql for name,sql in before.items()):raise SegmentProofUnavailable('segment migration changed previous source SQL')
        new_cookie=connection.execute('PRAGMA schema_version').fetchone()[0]
        if new_cookie!=cookie:
            from scripts.openbb_l1_unassigned_index import _rebind_schema_checkpoints
            _rebind_schema_checkpoints(connection,cookie,new_cookie)


class SegmentFacts:
    def __init__(self,connection):
        self.c=connection;install(connection)
        columns={row[1]:row for row in connection.execute(f'PRAGMA table_xinfo({TABLE})')}
        if not set(FIELDS)<=columns.keys() or columns['segment_id'][5]!=1:raise SegmentProofUnavailable('segment schema missing')
        for name in FIELDS:
            if columns[name][2].upper() not in (('INTEGER','INT','BIGINT') if name in NUMBERS else ('TEXT',)):
                raise SegmentProofUnavailable('segment affinity changed')
        known={name:_normal(sql) for name,sql in TRIGGERS.items()}
        actual={name:_normal(sql) for name,sql in connection.execute(f"SELECT name,sql FROM sqlite_schema WHERE type='trigger' AND tbl_name='{TABLE}'")}
        if actual!=known:raise SegmentProofUnavailable('unknown segment capture trigger')
        self.contract=_sha(_encode([POLICY,[[n,columns[n][2],columns[n][3],columns[n][5]] for n in FIELDS],actual]))
        row=connection.execute(f'SELECT body,sha256 FROM {HEAD} WHERE id=1').fetchone()
        if row:
            if _sha(row[0])!=row[1]:raise SegmentProofUnavailable('segment checkpoint corrupt')
            self.head=private_json.loads(row[0])
            if self.head['contract']!=self.contract:raise SegmentProofUnavailable('segment contribution contract changed')
        else:self.head=dict(contract=self.contract,cutoff=None,files=[None,0],groups=[None,0],dirty=[None,0])
        self.files=ProofMap(connection,'openbb.segment.files',root=self.head['files'][0],size=self.head['files'][1],route='digest_or_sha256',storage='zlib')
        self.groups=ProofMap(connection,'openbb.segment.groups',root=self.head['groups'][0],size=self.head['groups'][1],storage='zlib')
        self.dirty=ProofMap(connection,'openbb.segment.dirty',root=self.head['dirty'][0],size=self.head['dirty'][1],storage='zlib')
        self.changed=set();self.metrics=dict(source_rows_read=0,journal_rows=0,groups_changed=0)

    def _value(self,row):
        if row is None or row[-1]!='success':return None
        if any(type(row[i]) is not str for i in (0,1,2,8,9,10)) or any(type(row[i]) is not int or row[i]<0 for i in range(3,8)):
            raise SegmentProofUnavailable('unqualified segment values')
        return list(row)

    def row(self,key):
        record=self.c.execute('SELECT body,sha256 FROM l1_segment_facts_v1 WHERE segment_id=?',(key,)).fetchone()
        expected=self.files.get_many([key])[key]
        if record is None:
            if expected is not None:raise SegmentProofUnavailable('segment contribution missing')
            return None
        if record[1]!=expected or _sha(record[0])!=expected:raise SegmentProofUnavailable('segment contribution corrupt')
        value=private_json.loads(record[0])
        if value[0]!=key:raise SegmentProofUnavailable('segment contribution key differs')
        return dict(zip(FIELDS,value,strict=True))

    def rows(self,keys):
        keys=list(dict.fromkeys(keys));expected=self.files.get_many(keys);result={}
        for start in range(0,len(keys),400):
            selected=keys[start:start+400]
            for key,body,digest in self.c.execute('SELECT segment_id,body,sha256 FROM l1_segment_facts_v1 WHERE segment_id IN ('+','.join('?' for _ in selected)+')',selected):
                if digest!=expected[key] or _sha(body)!=digest:raise SegmentProofUnavailable('segment contribution corrupt')
                value=private_json.loads(body)
                if value[0]!=key:raise SegmentProofUnavailable('segment contribution key differs')
                result[key]=dict(zip(FIELDS,value,strict=True))
        if result.keys()!=set(keys):raise SegmentProofUnavailable('segment contribution batch missing')
        return result

    def _apply(self,rows,*,initial=False):
        deltas=defaultdict(lambda:dict(count=0,totals=Counter(),schema=Counter(),time=Counter()));updates={}
        for key,row in rows.items():
            old=None if initial else self.row(key);new=self._value(row)
            if (list(old.values()) if old else None)==new:continue
            for value,sign in ((old,-1),(dict(zip(FIELDS,new,strict=True)) if new else None,1)):
                if value is None:continue
                delta=deltas[value['endpoint']];delta['count']+=sign
                for name in NUMBERS:delta['totals'][name]+=sign*value[name]
                delta['schema'][value['schema_fingerprint']]+=sign;delta['time'][value['updated_at']]+=sign
            if new is None:self.c.execute('DELETE FROM l1_segment_facts_v1 WHERE segment_id=?',(key,));updates[key]=None
            else:
                body=_encode(new);digest=_sha(body)
                self.c.execute('INSERT INTO l1_segment_facts_v1 VALUES(?,?,?,?,?) ON CONFLICT(segment_id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256,endpoint=excluded.endpoint,path=excluded.path',
                               (key,body,digest,new[1],new[2]));updates[key]=digest
            self.changed.add(key)
            self.c.execute('INSERT OR IGNORE INTO l1_segment_fact_dirty_v1 VALUES(?)',(key,))
        self.files.update(updates)
        self.dirty.update(dict.fromkeys(updates,MEMBER))
        for endpoint,delta in deltas.items():
            group=self._group(endpoint);current=dict(group)
            current['count']+=delta['count']
            current['totals']={name:group['totals'][name]+delta['totals'][name] for name in NUMBERS}
            for kind in ('schema','time'):
                tree=OrderedCounts(self.c,'openbb.segment.'+kind+':'+endpoint,root=group[kind]);tree.add_many(delta[kind]);current[kind]=tree.root
            if current['count']<0 or any(n<0 for n in current['totals'].values()):raise SegmentProofUnavailable('negative segment aggregates')
            if not current['count']:
                if any(current['totals'].values()) or current['schema'] is not None or current['time'] is not None:
                    raise SegmentProofUnavailable('nonempty retired segment group')
                self.c.execute('DELETE FROM l1_segment_groups_v1 WHERE endpoint=?',(endpoint,));self.groups.update({endpoint:None})
            else:
                body=_encode(current);digest=_sha(_encode(endpoint)+body)
                self.c.execute('INSERT INTO l1_segment_groups_v1 VALUES(?,?,?) ON CONFLICT(endpoint) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(endpoint,body,digest));self.groups.update({endpoint:digest})
            self.metrics['groups_changed']+=1

    def _group(self,endpoint):
        row=self.c.execute('SELECT body,sha256 FROM l1_segment_groups_v1 WHERE endpoint=?',(endpoint,)).fetchone();expected=self.groups.get_many([endpoint])[endpoint]
        if row:
            if row[1]!=expected or _sha(_encode(endpoint)+row[0])!=expected:raise SegmentProofUnavailable('segment group corrupt')
            return private_json.loads(row[0])
        if expected is not None:raise SegmentProofUnavailable('segment group missing')
        return dict(count=0,totals=dict.fromkeys(NUMBERS,0),schema=None,time=None)

    def update(self):
        if self.c.in_transaction:raise SegmentProofUnavailable('segment facts require their own transaction')
        with self.c:
            self.c.execute('BEGIN IMMEDIATE')
            cutoff=self.c.execute('SELECT seq FROM sqlite_sequence WHERE name=?',(JOURNAL,)).fetchone();cutoff=cutoff[0] if cutoff else 0
            previous=self.head['cutoff']
            if previous is None:
                self._enroll_facts()
            else:
                expected=previous+1;keys=set()
                for seq,key in self.c.execute(f'SELECT seq,segment_id FROM {JOURNAL} WHERE seq>? AND seq<=? ORDER BY seq',(previous,cutoff)):
                    if seq!=expected or type(key) is not str:raise SegmentProofUnavailable('segment journal gap')
                    expected+=1;keys.add(key);self.metrics['journal_rows']+=1
                if expected!=cutoff+1:raise SegmentProofUnavailable('segment journal coverage lost')
                rows={key:self.c.execute('SELECT '+','.join(FIELDS)+f' FROM {TABLE} WHERE segment_id=?',(key,)).fetchone() for key in keys}
                self.metrics['source_rows_read']+=sum(row is not None for row in rows.values());self._apply(rows)
            current=dict(self.head,cutoff=cutoff,files=[self.files.root,self.files.size],groups=[self.groups.root,self.groups.size],dirty=[self.dirty.root,self.dirty.size])
            if current!=self.head or previous is None:
                body=_encode(current);self.c.execute(f'INSERT INTO {HEAD} VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(body,_sha(body)));self.head=current
            self.c.execute(f'DELETE FROM {JOURNAL} WHERE seq<=?',(cutoff,))
        return self

    def _enroll_facts(self):
        c=self.c
        for table in ('l1_segment_facts_v1','l1_segment_groups_v1','l1_segment_fact_dirty_v1'):
            if c.execute('SELECT 1 FROM '+table+' LIMIT 1').fetchone():
                raise SegmentProofUnavailable('uncheckpointed initial segment facts')
        aggregates=defaultdict(lambda:dict(count=0,totals=Counter(),schema=Counter(),time=Counter()))
        cursor=c.execute('SELECT '+','.join(FIELDS)+f" FROM {TABLE} WHERE status='success'")
        while batch:=cursor.fetchmany(1000):
            records=[];keys=[]
            for row in batch:
                value=self._value(row);key=value[0];body=_encode(value);digest=_sha(body)
                records.append((key,body,digest,value[1],value[2]));keys.append((key,));self.changed.add(key)
                group=aggregates[value[1]];group['count']+=1
                for i,name in enumerate(NUMBERS,3):group['totals'][name]+=value[i]
                group['schema'][value[8]]+=1;group['time'][value[9]]+=1
            c.executemany('INSERT INTO l1_segment_facts_v1 VALUES(?,?,?,?,?)',records)
            c.executemany('INSERT INTO l1_segment_fact_dirty_v1 VALUES(?)',keys)
            self.metrics['source_rows_read']+=len(batch)
        c.create_function('_segment_facts_route',1,self.files._address,deterministic=True)
        c.create_function('_segment_keys_route',1,address,deterministic=True)
        self.files.seed_sorted(c.execute('SELECT segment_id,sha256 FROM l1_segment_facts_v1 ORDER BY _segment_facts_route(segment_id)'))
        self.dirty.seed_sorted((key,MEMBER) for key, in c.execute('SELECT segment_id FROM l1_segment_fact_dirty_v1 ORDER BY _segment_keys_route(segment_id)'))
        for endpoint,value in aggregates.items():
            current=dict(count=value['count'],totals=dict(value['totals']))
            for kind in ('schema','time'):
                tree=OrderedCounts(c,'openbb.segment.'+kind+':'+endpoint)
                tree.seed_sorted(sorted(value[kind].items()));current[kind]=tree.root
            body=_encode(current);digest=_sha(_encode(endpoint)+body)
            c.execute('INSERT INTO l1_segment_groups_v1 VALUES(?,?,?)',(endpoint,body,digest))
        self.groups.seed_sorted(c.execute('SELECT endpoint,sha256 FROM l1_segment_groups_v1 ORDER BY _segment_keys_route(endpoint)'))
        self.metrics.update(groups_changed=len(aggregates),enrollment_strategy='bulk_rows_and_cartesian_ordered_seed')

    def dirty_keys(self):
        keys=[r[0] for r in self.c.execute('SELECT segment_id FROM l1_segment_fact_dirty_v1')]
        if len(keys)!=self.dirty.size or any(value!=MEMBER for value in self.dirty.get_many(keys).values()):
            raise SegmentProofUnavailable('segment dirty coverage lost')
        return keys

    def acknowledge_dirty(self,keys):
        if not keys:return
        for key in keys:self.c.execute('DELETE FROM l1_segment_fact_dirty_v1 WHERE segment_id=?',(key,))
        self.dirty.update(dict.fromkeys(keys));self.head['dirty']=[self.dirty.root,self.dirty.size]
        body=_encode(self.head);self.c.execute(f'UPDATE {HEAD} SET body=?,sha256=? WHERE id=1',(body,_sha(body)))

    def endpoint_statistics(self):
        names=[r[0] for r in self.c.execute('SELECT endpoint FROM l1_segment_groups_v1 ORDER BY endpoint')]
        if len(names)!=self.groups.size:raise SegmentProofUnavailable('segment endpoint membership lost')
        result={}
        for endpoint in names:
            value=self._group(endpoint);schemas=OrderedCounts(self.c,'openbb.segment.schema:'+endpoint,root=value['schema']);times=OrderedCounts(self.c,'openbb.segment.time:'+endpoint,root=value['time'])
            totals=value['totals']
            if any(n>=2**63 for n in totals.values()):raise sqlite3.OperationalError('integer overflow')
            result[endpoint]=dict(endpoint=endpoint,segment_count=value['count'],schema_variants=schemas.size,source_files=totals['source_files'],
                                  rows=totals['output_rows'],input_bytes=totals['source_bytes'],output_bytes=totals['output_bytes'],updated_at=times.maximum)
        return result

    def status_statistics(self,filters=()):
        return {name:dict(endpoint=name,active_segments=value['segment_count'],compacted_files=value['source_files'],
                          compacted_rows=self._group(name)['totals']['source_rows'],source_bytes=value['input_bytes'],
                          output_bytes=value['output_bytes'],latest_segment_at_utc=value['updated_at'])
                for name,value in self.endpoint_statistics().items() if not filters or name in filters}

    def keys(self):
        names=[r[0] for r in self.c.execute('SELECT segment_id FROM l1_segment_facts_v1 ORDER BY segment_id')]
        if len(names)!=self.files.size:raise SegmentProofUnavailable('segment membership lost')
        return names


class SegmentEvents:
    def __init__(self,connection,*,repository,output_dir,socket_path,contract,force_full=False):
        self.c=connection;self.root=Path(repository).absolute();self.output=Path(output_dir).resolve()
        self.logical=self.root/'data_openBB/compact_l1';self.physical=self.output/'compact_l1'
        from stockagent.live import incremental_source_checkpoint
        checkpoint_code=_sha(Path(incremental_source_checkpoint.__file__).read_bytes())
        self.socket=socket_path;self.contract=_sha(_encode([contract,checkpoint_code]));self.force_full=force_full
        self.facts=SegmentFacts(connection);self.frame=None;self.candidates=set();self.processed=set()
        row=connection.execute('SELECT body,sha256 FROM l1_segment_audit_head_v1 WHERE id=1').fetchone()
        if row and _sha(row[0])!=row[1]:raise SegmentProofUnavailable('segment audit checkpoint corrupt')
        self.head=private_json.loads(row[0]) if row else dict(declared=[None,0],source=None,accepted=None,files=None,paths=[None,0],pending=[None,0])
        self.declared=ProofMap(connection,'source.declared:aux:openbb:l1:derivatives',root=self.head['declared'][0],size=self.head['declared'][1],storage='zlib')
        self.paths=ProofMap(connection,'openbb.segment.logicalpaths',root=self.head['paths'][0],size=self.head['paths'][1],storage='zlib')
        self.pending=ProofMap(connection,'openbb.segment.auditpending',root=self.head['pending'][0],size=self.head['pending'][1],storage='zlib')
        self.view_receipts=ProofMap(connection,'openbb.segment.view-receipts',root=self.head.get('view_receipts',[None,0])[0],size=self.head.get('view_receipts',[None,0])[1],storage='zlib')
        self.view_sql=ProofMap(connection,'openbb.segment.view-sql',root=self.head.get('view_sql',[None,0])[0],size=self.head.get('view_sql',[None,0])[1],storage='zlib')
        self.view_buffers={};self.view_leaf_flags={}
        self.metrics=dict(scope_reconciliations=0,scope_names_sent=0,segments_selected=0)
        self.refresh()

    def logical_path(self,value):
        absolute=os.path.abspath(value);physical=str(self.physical)+os.sep;logical=str(self.logical)+os.sep
        if absolute.startswith(physical):return logical+absolute[len(physical):]
        if absolute.startswith(logical):return absolute
        raise SegmentProofUnavailable('derivative outside the enrolled OpenBB output namespace')

    def refresh(self):
        if self.frame:self.frame.close();self.frame=None
        known_base=self.head.get('delivered_declared',(self.head.get('accepted') or {}).get('declared'))
        old_files=self.head.get('files');self.facts.changed.clear();self.facts.update()
        dirty=set(self.facts.dirty_keys());changed=set(dirty)
        first=old_files is None
        if first:changed=set(self.facts.keys())
        with self.c:
            self.c.execute('BEGIN IMMEDIATE')
            if first:self._enroll_paths(changed)
            for key in (() if first else changed):
                old=[r[0] for r in self.c.execute('SELECT path FROM l1_segment_logicalpaths_v1 WHERE segment_id=?',(key,))]
                new=self.facts.row(key);new_path=self.logical_path(new['output_path']) if new else None
                if new is None:
                    self.c.execute('DELETE FROM l1_segment_view_receipts_v1 WHERE segment_id=?',(key,))
                    self.view_receipts.update({key:None});self.view_sql.update({key:None})
                for path in old:
                    if self.paths.get_many([path])[path]!=_sha(_encode(key)):raise SegmentProofUnavailable('segment output path binding corrupt')
                    if path!=new_path:
                        self.c.execute('DELETE FROM l1_segment_logicalpaths_v1 WHERE path=?',(path,));self.paths.update({path:None});self.declared.update({path:None})
                        self.c.execute('INSERT INTO l1_segment_scope_outbox_v1 VALUES(?,0) ON CONFLICT(path) DO UPDATE SET present=0',(path,))
                if new_path and new_path not in old:
                    self.c.execute('INSERT INTO l1_segment_logicalpaths_v1 VALUES(?,?)',(new_path,key));self.paths.update({new_path:_sha(_encode(key))});self.declared.update({new_path:MEMBER})
                    self.c.execute('INSERT INTO l1_segment_scope_outbox_v1 VALUES(?,1) ON CONFLICT(path) DO UPDATE SET present=1',(new_path,))
            if not first:self._pend(changed)
            self.head.update(files=[self.facts.files.root,self.facts.files.size],declared=[self.declared.root,self.declared.size],
                             paths=[self.paths.root,self.paths.size],pending=[self.pending.root,self.pending.size])
            self.facts.acknowledge_dirty(dirty);self._save()
        pended=set(changed)
        changes={p:bool(n) for p,n in self.c.execute('SELECT path,present FROM l1_segment_scope_outbox_v1')}
        def members():
            names=[r[0] for r in self.c.execute('SELECT path FROM l1_segment_logicalpaths_v1')]
            if len(names)!=self.declared.size or any(v!=MEMBER for v in self.declared.get_many(names).values()):raise SegmentProofUnavailable('segment declaration coverage lost')
            return names
        self.frame=synchronize_scope(self.root,self.socket,'aux:openbb:l1:derivatives',[self.declared.root,self.declared.size],changes,members,
                                     metrics=self.metrics,known_base=known_base)
        proof=self.frame.owner('aux:openbb:l1:derivatives');source=[proof.root,proof.size,self.frame.head['epoch'],self.frame.head['sequence']]
        previous=self.head['source']
        complete=previous is None or self.force_full or (self.head.get('accepted') or {}).get('contract')!=self.contract
        from stockagent.live.incremental_source_checkpoint import SourceCheckpoint
        with self.c:
            self.c.execute('BEGIN IMMEDIATE')
            mirrored=self.head.get('source_mirror')==1
            if not mirrored and previous is not None and previous[:2]!=source[:2] and not complete:
                raise SegmentProofUnavailable('source mirror enrollment requires an explicit audit')
            checkpoint=SourceCheckpoint(self.c,proof.namespace)
            paths=checkpoint.update(proof,previous[:2] if mirrored else None)
            self.head['source_mirror']=1
            self.metrics['source_checkpoint']=checkpoint.metrics
            if complete:paths=()
            for path in paths:
                row=self.c.execute('SELECT segment_id FROM l1_segment_logicalpaths_v1 WHERE path=?',(path,)).fetchone()
                if row:
                    if self.paths.get_many([path])[path]!=_sha(_encode(row[0])):raise SegmentProofUnavailable('changed segment path corrupt')
                    changed.add(row[0])
            self._pend(changed-pended);pended.update(changed)
            self.head.update(source=source,pending=[self.pending.root,self.pending.size]);self._save()
        if complete:
            changed.update(self.facts.keys())
        with self.c:
            self._pend(changed-pended)
            self.head.update(source=source,pending=[self.pending.root,self.pending.size],delivered_declared=[self.declared.root,self.declared.size])
            self.c.execute('DELETE FROM l1_segment_scope_outbox_v1');self._save()
        keys=[r[0] for r in self.c.execute('SELECT segment_id FROM l1_segment_audit_pending_v1')]
        if len(keys)!=self.pending.size or any(v!=MEMBER for v in self.pending.get_many(keys).values()):
            raise SegmentProofUnavailable('pending segment coverage lost')
        self.candidates=set(keys)
        return self

    def _enroll_paths(self,keys):
        """Capture rows in batches and seed each initial authenticated node once.

        The surrounding caller transaction still owns path/outbox/pending and
        checkpoint publication. No source scan or declaration is skipped.
        """
        for table in ('l1_segment_logicalpaths_v1','l1_segment_scope_outbox_v1','l1_segment_audit_pending_v1'):
            if self.c.execute('SELECT 1 FROM '+table+' LIMIT 1').fetchone():
                raise SegmentProofUnavailable('uncheckpointed segment enrollment rows')
        if self.paths.size or self.declared.size or self.pending.size:
            raise SegmentProofUnavailable('uncheckpointed segment enrollment roots')
        names=list(keys)
        for start in range(0,len(names),800):
            records=self.facts.rows(names[start:start+800]);rows=[]
            for key,row in records.items():rows.append((self.logical_path(row['output_path']),key))
            self.c.executemany('INSERT INTO l1_segment_logicalpaths_v1 VALUES(?,?)',rows)
            self.c.executemany('INSERT INTO l1_segment_scope_outbox_v1 VALUES(?,1)',((path,) for path,key in rows))
            self.c.executemany('INSERT INTO l1_segment_audit_pending_v1 VALUES(?)',((key,) for path,key in rows))
        self.c.create_function('_segment_initial_route',1,address,deterministic=True)
        self.paths.seed_sorted((path,_sha(_encode(key))) for path,key in self.c.execute(
            'SELECT path,segment_id FROM l1_segment_logicalpaths_v1 ORDER BY _segment_initial_route(path)'))
        self.declared.seed_sorted((path,MEMBER) for path, in self.c.execute(
            'SELECT path FROM l1_segment_logicalpaths_v1 ORDER BY _segment_initial_route(path)'))
        self.pending.seed_sorted((key,MEMBER) for key, in self.c.execute(
            'SELECT segment_id FROM l1_segment_audit_pending_v1 ORDER BY _segment_initial_route(segment_id)'))
        self.metrics['enrollment_strategy']='bulk_rows_then_once_per_proof_node'
        self.metrics['enrollment_paths']=len(names)

    def _pend(self,keys):
        updates={}
        for key in keys:
            present=self.facts.row(key) is not None
            if present:self.c.execute('INSERT OR IGNORE INTO l1_segment_audit_pending_v1 VALUES(?)',(key,))
            else:self.c.execute('DELETE FROM l1_segment_audit_pending_v1 WHERE segment_id=?',(key,))
            updates[key]=MEMBER if present else None
        self.pending.update(updates)

    def _save(self):
        self.head.update(view_receipts=[self.view_receipts.root,self.view_receipts.size],view_sql=[self.view_sql.root,self.view_sql.size])
        body=_encode(self.head);digest=_sha(body)
        row=self.c.execute('SELECT sha256 FROM l1_segment_audit_head_v1 WHERE id=1').fetchone()
        if row and row[0]==digest:return
        self.c.execute('INSERT INTO l1_segment_audit_head_v1 VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(body,digest))

    def audit_rows(self,filters=()):
        for key in sorted(self.candidates):
            row=self.facts.row(key)
            if row is not None and (not filters or row['endpoint'] in filters):
                self.metrics['segments_selected']+=1;yield row
            self.processed.add(key)

    def signature(self,row):
        identity=self.frame.identity(self.logical_path(row['output_path']))
        return tuple(identity[:5])

    def row_for_path(self,path):
        logical=self.logical_path(path)
        row=self.c.execute('SELECT segment_id FROM l1_segment_logicalpaths_v1 WHERE path=?',(logical,)).fetchone()
        expected=self.paths.get_many([logical])[logical]
        if row is None or expected!=_sha(_encode(row[0])):
            raise SegmentProofUnavailable('view source path is not an authenticated segment')
        record=self.facts.row(row[0])
        if record is None or self.logical_path(record['output_path'])!=logical:
            raise SegmentProofUnavailable('view source contribution differs')
        return record,self.frame.observation(logical)

    def rows_for_paths(self,paths):
        """Batch the proof vectors already required by changed view SQL.

        This performs no filesystem traversal or footer read. Normal unchanged
        publication never calls it; sparse audit still uses point lookups.
        """
        from stockagent.live.source_event_index import _value_digest
        logical={self.logical_path(path):path for path in paths};names=list(logical)
        expected=self.paths.get_many(names);bindings={};observed={}
        owner='aux:openbb:l1:derivatives';source_expected=self.frame.owner(owner).get_many(names)
        for start in range(0,len(names),400):
            selected=names[start:start+400];slots=','.join('?' for _ in selected)
            for path,key in self.c.execute('SELECT path,segment_id FROM l1_segment_logicalpaths_v1 WHERE path IN ('+slots+')',selected):
                if expected[path]!=_sha(_encode(key)):raise SegmentProofUnavailable('view path contribution corrupt')
                bindings[path]=key
            for path,body,digest in self.frame.connection.execute('SELECT path,body,sha256 FROM source_files WHERE owner=? AND path IN ('+slots+')',[owner,*selected]):
                if digest!=source_expected[path] or _value_digest(owner,path,body)!=digest:
                    raise SegmentProofUnavailable('view source identity corrupt')
                observed[path]=private_json.loads(body)
        if bindings.keys()!=logical.keys() or observed.keys()!=logical.keys():raise SegmentProofUnavailable('view source batch coverage lost')
        records=self.facts.rows(bindings.values());result={}
        for path,key in bindings.items():
            row=records[key]
            if self.logical_path(row['output_path'])!=path:raise SegmentProofUnavailable('view source contribution differs')
            result[logical[path]]=(row,observed[path])
        return result

    def _view_value(self,row,signature,physical_identity):
        path=os.path.abspath(row['output_path']);plain=not self.frame.observation(self.logical_path(path))['dependencies']
        proof=[row['segment_id'],path,list(signature),row['output_rows'],row['schema_fingerprint'],physical_identity]
        body=_encode([row['endpoint'],proof,plain])
        # Only SQL binding semantics belong in this root. A data/mtime change
        # with identical qualified physical schema does not change view SQL.
        semantic=[row['endpoint'],row['segment_id'],path,physical_identity,plain]
        if physical_identity is None:semantic.extend([list(signature),row['schema_fingerprint']])
        return path,body,_sha(body),_sha(_encode(semantic)),plain

    def record_view_input(self,row,signature,physical_identity):
        path,body,digest,semantic,plain=self._view_value(row,signature,physical_identity)
        self.view_buffers[row['segment_id']]=(body,digest,semantic);self.view_leaf_flags[path]=plain

    def restore_view_input(self,row,signature,physical_identity):
        path,body,digest,semantic,plain=self._view_value(row,signature,physical_identity);key=row['segment_id']
        if self.view_receipts.get_many([key])[key]!=digest or self.view_sql.get_many([key])[key]!=semantic:
            raise SegmentProofUnavailable('repaired view receipt differs from its accepted root')
        with self.c:self.c.execute('INSERT INTO l1_segment_view_receipts_v1 VALUES(?,?,?) ON CONFLICT(segment_id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(key,body,digest))
        self.view_leaf_flags[path]=plain

    def view_records(self,requests):
        expected=self.view_receipts.get_many(requests);result={}
        keys=list(requests)
        for start in range(0,len(keys),400):
            selected=keys[start:start+400]
            for key,body,digest in self.c.execute('SELECT segment_id,body,sha256 FROM l1_segment_view_receipts_v1 WHERE segment_id IN ('+','.join('?' for _ in selected)+')',selected):
                if digest!=expected[key] or _sha(body)!=digest:raise SegmentProofUnavailable('view receipt corrupt')
                value=private_json.loads(body);proof=value[1]
                if proof[0]!=key or proof[1]!=requests[key]:raise SegmentProofUnavailable('view receipt path differs')
                result[key]=value
        for key in keys:
            if expected[key] is None:raise SegmentProofUnavailable('view receipt coverage lost')
            result.setdefault(key,None)
        return result

    def _flush_views(self):
        if not self.view_buffers:return
        self.c.executemany('INSERT INTO l1_segment_view_receipts_v1 VALUES(?,?,?) ON CONFLICT(segment_id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',
                           [(key,body,digest) for key,(body,digest,semantic) in self.view_buffers.items()])
        self.view_receipts.update({key:value[1] for key,value in self.view_buffers.items()})
        self.view_sql.update({key:value[2] for key,value in self.view_buffers.items()});self.view_buffers.clear()

    def sql_input_root(self):return self.view_sql.root

    def _acceptance(self):
        return dict(contract=self.contract,files=self.head['files'],source=self.head['source'][:2],declared=self.head['declared'],
                    view_receipts=[self.view_receipts.root,self.view_receipts.size],view_sql=[self.view_sql.root,self.view_sql.size])

    def finish_audit(self):
        with self.c:
            self._flush_views()
            for key in self.processed:self.c.execute('DELETE FROM l1_segment_audit_pending_v1 WHERE segment_id=?',(key,))
            self.pending.update(dict.fromkeys(self.processed));self.head['pending']=[self.pending.root,self.pending.size];self._save()
        self.candidates-=self.processed;self.processed.clear()
        # Coverage from the just completed baseline must survive refresh even
        # before a new accepted root is saved. File changes still enqueue work.
        if not self.candidates:
            self.head['accepted']=self._acceptance()
            with self.c:self._save()
        self.force_full=False
        cutoff=self.c.execute('SELECT seq FROM sqlite_sequence WHERE name=?',(JOURNAL,)).fetchone()
        if (cutoff[0] if cutoff else 0)==self.facts.head['cutoff']:
            # No segment was retired/replaced by this audit. The original
            # observed frame is still its input; publication's final barrier
            # checks mutations during the scan. Do not repeat that barrier here.
            if self.candidates:raise SegmentProofUnavailable('segment audit left unverified changed outputs')
            return
        self.refresh()
        # refresh sees the status mutations which retired bad derivatives;
        # no retired segment needs a second footer read.
        self.candidates={key for key in self.candidates if self.facts.row(key) is not None}
        if self.candidates:raise SegmentProofUnavailable('segment audit left unverified changed outputs')
        self.head['accepted']=self._acceptance()
        with self.c:self._save()

    def bound_root(self):
        if self.view_receipts.size!=self.facts.files.size or self.view_sql.size!=self.facts.files.size:
            raise SegmentProofUnavailable('view input proof coverage differs from active segments')
        expected=self._acceptance()
        if self.head.get('accepted')!=expected or self.candidates:raise SegmentProofUnavailable('segment inputs are not fully audited')
        return _sha(_encode(expected))

    def fence(self):
        before=self.bound_root();cutoff=self.c.execute('SELECT seq FROM sqlite_sequence WHERE name=?',(JOURNAL,)).fetchone()
        if (cutoff[0] if cutoff else 0)!=self.facts.head['cutoff']:raise SegmentProofUnavailable('segment contract changed after audit')
        with SourceFrame.live(self.root,self.socket) as frame:
            proof=frame.owner('aux:openbb:l1:derivatives')
            if [proof.root,proof.size]!=self.head['source'][:2]:raise SegmentProofUnavailable('derivative changed after audit')
        return before

    def close(self):
        if self.frame:self.frame.close();self.frame=None
