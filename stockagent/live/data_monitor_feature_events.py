"""Source-event file contributions for the canonical incremental field owner."""
from collections import Counter
import hashlib
from types import SimpleNamespace

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,ProofError,install as install_map

POLICY='monitor-source-contributions-v1'


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def _count_digest(n):return _sha(_encode(n)) if n else None
def _context_digest(owner,body):return _sha(_encode(owner)+body)


def install(c):
    install_map(c)
    c.execute('CREATE TABLE IF NOT EXISTS owner_source_heads(owner TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID')
    c.execute('CREATE TABLE IF NOT EXISTS owner_source_files(owner TEXT,path TEXT,block TEXT,PRIMARY KEY(owner,path)) WITHOUT ROWID')


def context(c,owner):
    from stockagent.live.data_monitor_feature_math import _MathProofError
    row=c.execute('SELECT body,sha256 FROM owner_source_heads WHERE owner=?',(owner,)).fetchone()
    if row is None:return None
    if _context_digest(owner,row[0])!=row[1]:raise _MathProofError('owner source checkpoint corrupt')
    value=private_json.loads(row[0])
    if value['policy']!=POLICY:raise _MathProofError('owner source policy changed')
    return value


def validate_complete_counts(c,owner,counts,root):
    from stockagent.live.data_monitor_feature_math import _root
    head=context(c,owner)
    if head is None or head['facts_root']!=root:return _root(counts.items())==root
    proof=ProofMap(c,'monitor.blocks:'+owner,root=head['counts'][0],size=head['counts'][1])
    if len(counts)!=proof.size:return False
    expected=proof.get_many(list(counts))
    return all(_count_digest(n)==expected[key] for key,n in counts.items())


class _EventCounts:
    def __init__(self,c,owner,head,deltas):
        from stockagent.live.data_monitor_feature_math import _MathProofError
        self.proof=ProofMap(c,'monitor.blocks:'+owner,root=head['counts'][0],size=head['counts'][1])
        self.prior_root=head['facts_root'];self.deltas={k:n for k,n in deltas.items() if n}
        self.references=head['references']+sum(self.deltas.values());self.values={};self.reads=0
        expected=self.proof.get_many(list(self.deltas))
        for key,delta in self.deltas.items():
            row=c.execute('SELECT n FROM owner_blocks WHERE owner=? AND key=?',(owner,key)).fetchone()
            prior=row[0] if row else 0
            if type(prior) is not int or prior<0 or _count_digest(prior)!=expected[key]:
                raise _MathProofError('owner block count corrupt')
            n=prior+delta
            if n<0:raise _MathProofError('negative owner block count')
            self.values[key]=n;self.reads+=int(row is not None)
        if self.references<0:raise _MathProofError('negative owner reference total')

    def __getitem__(self,key):return self.values[key]
    def seal(self):
        self.proof.update({key:_count_digest(n) for key,n in self.values.items()})
        return self.proof.root


def _block(store,dataset,info):
    if info is None:return '',None
    source=SimpleNamespace(by_schema={info['schema_id']:[info]},schemas=dataset.schemas)
    counts,blocks,_=store._inputs(source,need_order=False)
    key=next(iter(counts));return key,blocks[key]


def _accepted(snapshot,dataset,path):
    from stockagent.live import data_monitor_inventory as inv
    frame=snapshot.source_frame
    try:identity=frame.identity(path)
    except KeyError:return None
    entry=snapshot.payload['files'].get(path)
    if not isinstance(entry,inv._RUNTIME_MAPPING_TYPES) or entry.get('file_identity')!=identity:return None
    return inv._feature_stats(entry,dataset.schemas)


def _save(c,owner,head):
    body=_encode(head)
    c.execute('INSERT INTO owner_source_heads VALUES(?,?,?) ON CONFLICT(owner) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',
              (owner,body,_context_digest(owner,body)))


def _record_event(snapshot,dataset):
    cache=getattr(snapshot,'record_frame',None)
    if cache is None:return {}
    return dict(record_epoch=cache.events.head['epoch'],record_sequence=cache.events.head['sequence'],
                record_root=dataset.record_facts_root)


def _same_record(head,event):
    return not event or all(head.get(key)==event[key] for key in ('record_epoch','record_root'))


def advance(c,owner,root,event):
    head=context(c,owner)
    if (head is None or head['facts_root']!=root or head['input_root']!=event['input_root']
            or not _same_record(head,{k:v for k,v in event.items() if k.startswith('record_')})):return
    if any(head.get(key)!=value for key,value in event.items()):
        head.update(event);_save(c,owner,head)


def retire(c,owner):
    for table in ('owner_source_files','owner_source_heads'):c.execute('DELETE FROM '+table+' WHERE owner=?',(owner,))
    for namespace in ('monitor.blocks:','monitor.files:'):ProofMap.retire(c,namespace+owner)


def _enroll(store,dataset,snapshot,*,changed_only,publication_root):
    from stockagent.live.data_monitor_feature_math import _MathProofError
    c=store.connection;owner=dataset.dataset_id;frame=snapshot.source_frame
    counts=Counter();files={};blocks={}
    source_proof=frame.owner(owner)
    for path in frame.selected[owner]:
        path=str(path);key,block=_block(store,dataset,_accepted(snapshot,dataset,path))
        files[path]=key
        if key:counts[key]+=1;blocks[key]=block
    if len(files)!=source_proof.size:
        raise _MathProofError('source file contributions differ from the verified feature frame')
    # The accepted header/schema and authenticated source membership are the
    # inputs in both reductions. Reading the same cache through by_schema a
    # second time adds no independent proof. Derive the exact block counts once.
    rows,audit=store._update(dataset,counts,blocks,None,
                            changed_only=changed_only,publication_root=publication_root,seed_from_blocks=True)
    retire(c,owner)
    file_proof=ProofMap(c,'monitor.files:'+owner)
    file_proof.update({path:_sha(_encode(key)) for path,key in files.items()})
    c.executemany('INSERT INTO owner_source_files VALUES(?,?,?)',((owner,path,key) for path,key in files.items()))
    count_proof=ProofMap(c,'monitor.blocks:'+owner)
    count_proof.update({key:_count_digest(n) for key,n in counts.items()})
    c.execute('UPDATE owners SET blocks_root=? WHERE owner=?',(count_proof.root,owner))
    c.execute('INSERT OR IGNORE INTO outbox_roots VALUES(?,?)',(owner,count_proof.root))
    head=dict(policy=POLICY,epoch=frame.head['epoch'],sequence=frame.head['sequence'],
              input_root=source_proof.root,files=[file_proof.root,file_proof.size],
              counts=[count_proof.root,count_proof.size],references=sum(counts.values()),facts_root=count_proof.root)
    head.update(_record_event(snapshot,dataset))
    _save(c,owner,head)
    audit.update(facts_root=count_proof.root,source_state='enrolled_owner_sources',source_files_read=len(files),
                 owner_blocks_read=len(counts))
    return rows,audit


def event_rows(store,dataset,snapshot,*,changed_only,publication_root):
    from stockagent.live.data_monitor_feature_math import _MathProofError,_OutboxProofError,EMPTY_PENDING_ROOT
    from stockagent.live.source_event_index import SourceProofUnavailable
    frame=snapshot.source_frame
    if frame is None or snapshot.payload is None or snapshot.verified_features is None:
        raise SourceProofUnavailable('source-event math requires the verified record frame')
    if not any(value is dataset for value in snapshot.verified_features.datasets):
        raise SourceProofUnavailable('feature owner does not belong to this verified frame')
    c=store.connection;owner=dataset.dataset_id
    store._stats.clear();store._schemas.clear()
    # Unchanged owners need no SQLite write transaction. Advance their source
    # cursors together with the existing durable public-generation ack.
    try:head=context(c,owner)
    except _MathProofError:head=None
    checkpoint=c.execute('SELECT blocks_root,projection_root,pending_root,field_count FROM owners WHERE owner=?',(owner,)).fetchone()
    source=frame.owner(owner)
    record=_record_event(snapshot,dataset)
    if (head is not None and checkpoint is not None and _same_record(head,record)
            and head['input_root']==source.root and head['files'][1]==source.size
            and checkpoint[0]==checkpoint[1]==publication_root==head['facts_root']
            and checkpoint[2]==EMPTY_PENDING_ROOT):
        store._event_ack[owner]=dict(epoch=frame.head['epoch'],sequence=frame.head['sequence'],input_root=source.root,**record)
        return [],dict(state='incremental',source_state='unchanged_source_events',facts_root=head['facts_root'],
            fields_total=checkpoint[3],pending_fields=0,projection_recovery=False,deleted_fields=[],
            source_files_read=0,owner_blocks_read=0,field_rows_read=0,field_rows_written=0,
            changed_block_keys=0,block_terms_decoded=0,stats_references=head['references'],global_rebuilds=0)
    with c:
        c.execute('BEGIN IMMEDIATE')
        try:
            return _event_rows(store,dataset,snapshot,changed_only=changed_only,publication_root=publication_root)
        except _OutboxProofError:
            c.rollback();c.execute('BEGIN IMMEDIATE')
            for table in ('pending_fields','outbox_roots'):c.execute('DELETE FROM '+table+' WHERE owner=?',(owner,))
            c.execute('UPDATE owners SET pending_root=?,projection_root=NULL WHERE owner=?',(EMPTY_PENDING_ROOT,owner))
            rows,audit=_event_rows(store,dataset,snapshot,changed_only=False,publication_root=publication_root)
            audit.update(state='repaired_outbox',projection_recovery=True)
            return rows,audit
        except (_MathProofError,ProofError):
            # Roll back partial deltas before affected-owner reconstruction.
            c.rollback();c.execute('BEGIN IMMEDIATE')
            keys=[r[0] for r in c.execute('SELECT key FROM owner_blocks WHERE owner=?',(owner,))]
            for table in ('field_totals','owner_blocks','owners','pending_fields','outbox_roots'):
                c.execute('DELETE FROM '+table+' WHERE owner=?',(owner,))
            ProofMap.retire(c,'monitor.fields:'+owner);retire(c,owner)
            rows,audit=_enroll(store,dataset,snapshot,changed_only=False,publication_root=publication_root)
            store._collect_blocks(keys)
            audit.update(state='repaired_owner',projection_recovery=True)
            return rows,audit


def _event_rows(store,dataset,snapshot,*,changed_only,publication_root):
    from stockagent.live.data_monitor_feature_math import _MathProofError
    c=store.connection;owner=dataset.dataset_id;frame=snapshot.source_frame
    head=context(c,owner)
    checkpoint=c.execute('SELECT blocks_root FROM owners WHERE owner=?',(owner,)).fetchone()
    source_proof=frame.owner(owner);record=_record_event(snapshot,dataset)
    if (head is None or checkpoint is None or checkpoint[0]!=head['facts_root']
            or head['epoch']!=frame.head['epoch'] and head['input_root']!=source_proof.root
            or record and head.get('record_epoch')!=record['record_epoch']):
        return _enroll(store,dataset,snapshot,changed_only=changed_only,publication_root=publication_root)
    changed=(frame.delta(head['epoch'],head['sequence'],owner=owner).get(owner,set())
             if source_proof.root!=head['input_root'] else set())
    if record and head.get('record_root')!=record['record_root']:
        changed|=snapshot.record_frame.events.delta(head['record_epoch'],head['record_sequence'],owner=owner).get(owner,set())
    file_proof=ProofMap(c,'monitor.files:'+owner,root=head['files'][0],size=head['files'][1])
    expected=file_proof.get_many(list(changed));deltas=Counter();blocks={};updates={};files_read=0
    for path in changed:
        row=c.execute('SELECT block FROM owner_source_files WHERE owner=? AND path=?',(owner,path)).fetchone()
        if (_sha(_encode(row[0])) if row else None)!=expected[path]:raise _MathProofError('owner file contribution corrupt')
        if row:
            files_read+=1
            if row[0]:deltas[row[0]]-=1
        present=source_proof.get_many([path])[path] is not None
        if present:
            key,block=_block(store,dataset,_accepted(snapshot,dataset,path))
            if key:deltas[key]+=1;blocks[key]=block
            c.execute('INSERT INTO owner_source_files VALUES(?,?,?) ON CONFLICT(owner,path) DO UPDATE SET block=excluded.block',(owner,path,key))
            updates[path]=_sha(_encode(key))
        else:
            c.execute('DELETE FROM owner_source_files WHERE owner=? AND path=?',(owner,path));updates[path]=None
    file_proof.update(updates)
    if file_proof.size!=source_proof.size:raise _MathProofError('owner source membership coverage differs')
    counts=_EventCounts(c,owner,head,deltas)
    rows,audit=store._update(dataset,counts,blocks,None,changed_only=changed_only,
                              publication_root=publication_root,event_counts=counts)
    head.update(epoch=frame.head['epoch'],sequence=frame.head['sequence'],input_root=source_proof.root,files=[file_proof.root,file_proof.size],
                counts=[counts.proof.root,counts.proof.size],references=counts.references,facts_root=audit['facts_root'])
    head.update(record)
    _save(c,owner,head)
    audit.update(source_state='incremental_source_events',source_files_read=files_read,
                 owner_blocks_read=counts.reads,block_proof=dict(counts.proof.metrics))
    return rows,audit
