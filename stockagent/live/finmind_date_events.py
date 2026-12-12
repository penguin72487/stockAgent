"""FinMind receipt and date membership deltas in the canonical bar cache.

Task contributions select explicit receipt names. Separate observed file scopes
invalidate receipts and payloads even when no task changes. Private membership,
date references and the outbox commit together; actor delivery may be retried.
"""
from collections import Counter,defaultdict
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,DeferredProofMap
from stockagent.live.source_event_scopes import MEMBER,synchronize_scope


POLICY='finmind-date-events-v1'


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def _count(n):return _sha(_encode(n)) if n else None


class FinMindDateEvents:
    def __init__(self,queue,census,sources,frame):
        self.queue,self.census,self.sources,self.frame=queue,census,sources,frame
        self.c,self.provider,self.root=queue.connection,queue.provider,queue.root
        self.base=str(queue.base);self.group_cache={};self.queue_receipt_proofs={}
        self.metrics=dict(receipt_reads=0,receipt_rows_read=0,payload_paths_checked=0,scope_reconciliations=0,scope_names_sent=0)
        for sql in (
            'CREATE TABLE IF NOT EXISTS fm_date_heads(provider TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS fm_date_receipts(provider TEXT,path TEXT,body BLOB,sha256 TEXT,pending INTEGER,PRIMARY KEY(provider,path)) WITHOUT ROWID',
            'CREATE INDEX IF NOT EXISTS fm_date_pending_receipts ON fm_date_receipts(provider,path) WHERE pending=1',
            'CREATE TABLE IF NOT EXISTS fm_date_groups(provider TEXT,dataset TEXT,body BLOB,sha256 TEXT,PRIMARY KEY(provider,dataset)) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS fm_date_links(provider TEXT,dataset TEXT,receipt TEXT,n INTEGER,payload TEXT,PRIMARY KEY(provider,dataset,receipt)) WITHOUT ROWID',
            'CREATE INDEX IF NOT EXISTS fm_date_link_receipt ON fm_date_links(provider,receipt,dataset)',
            'CREATE TABLE IF NOT EXISTS fm_date_payloads(provider TEXT,dataset TEXT,path TEXT,n INTEGER,PRIMARY KEY(provider,dataset,path)) WITHOUT ROWID',
            'CREATE INDEX IF NOT EXISTS fm_date_payload_path ON fm_date_payloads(provider,path,dataset)',
            'CREATE TABLE IF NOT EXISTS fm_date_wanted(provider TEXT,path TEXT,n INTEGER,PRIMARY KEY(provider,path)) WITHOUT ROWID',
        ):self.c.execute(sql)
        row=self.c.execute('SELECT body,sha256 FROM fm_date_heads WHERE provider=?',(self.provider,)).fetchone()
        if row:
            if _sha(_encode(self.provider)+row[0])!=row[1]:raise ValueError('FinMind date checkpoint corrupt')
            self.head=private_json.loads(row[0])
            if self.head['policy']!=POLICY:raise ValueError('FinMind date policy requires enrollment')
        else:self.head=dict(policy=POLICY,receipts=[None,0],groups=[None,0],wanted=[None,0],declared=[None,0],receipt_source=None,payload_source=None)
        self.receipts=self._map('finmind.date.receipts:'+self.provider,self.head['receipts'])
        self.groups=self._map('finmind.date.groups:'+self.provider,self.head['groups'])
        self.wanted=self._map('finmind.date.wanted:'+self.provider,self.head['wanted'])
        self.declared=self._map('source.declared:aux:finmind:'+self.provider+':payloads',self.head['declared'])
        self.changed_payloads=defaultdict(set)

    def _map(self,name,pair):return DeferredProofMap(ProofMap(self.c,name,root=pair[0],size=pair[1],storage='zlib'))

    def _queue_receipts(self,dataset):
        if dataset not in self.queue_receipt_proofs:
            value=self.queue._group(dataset)
            self.queue_receipt_proofs[dataset]=self.queue._map('finmind.receipts:'+self.provider+':'+dataset,value['receipts'])
        return self.queue_receipt_proofs[dataset]

    def _group(self,dataset):
        if dataset in self.group_cache:return self.group_cache[dataset]
        row=self.c.execute('SELECT body,sha256 FROM fm_date_groups WHERE provider=? AND dataset=?',(self.provider,dataset)).fetchone()
        expected=self.groups.get_many([dataset])[dataset]
        if row:
            if row[1]!=expected or _sha(_encode([self.provider,dataset])+row[0])!=expected:
                raise ValueError('FinMind date group corrupt')
            head=private_json.loads(row[0])
        else:
            if expected is not None:raise ValueError('FinMind date group missing')
            head=dict(links=[None,0],payloads=[None,0],identities=[None,0],unresolved=0)
        value={'head':head}
        for kind in ('links','payloads','identities'):
            value[kind]=self._map('finmind.date.'+kind+':'+self.provider+':'+dataset,head[kind])
        self.group_cache[dataset]=value;return value

    def _save_groups(self):
        updates={}
        for dataset,value in self.group_cache.items():
            head=value['head']
            for kind in ('links','payloads','identities'):head[kind]=[value[kind].root,value[kind].size]
            body=_encode(head);digest=_sha(_encode([self.provider,dataset])+body)
            if self.groups.get_many([dataset])[dataset]==digest:continue
            self.c.execute('INSERT INTO fm_date_groups VALUES(?,?,?,?) ON CONFLICT(provider,dataset) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',
                           (self.provider,dataset,body,digest));updates[dataset]=digest
        self.groups.update(updates)

    def _outbox(self,kind):
        return {path:bool(present) for path,present in self.c.execute('SELECT path,present FROM fm_monitor_outbox WHERE provider=? AND kind=?',(self.provider,kind))}

    def _members(self, kind, proof):
        table = 'fm_monitor_wanted' if kind == 'receipts' else 'fm_date_wanted'
        names = [row[0] for row in self.c.execute(
            f'SELECT path FROM {table} WHERE provider=?', (self.provider,),
        )]
        if len(names) != proof.size or any(value != MEMBER for value in proof.get_many(names).values()):
            raise ValueError('FinMind declared scope membership differs')
        return names

    @contextmanager
    def _scope(self,kind,proof):
        owner='aux:finmind:'+self.provider+':'+kind;target=[proof.root,proof.size]
        try:enrolled=self.frame.scope_info(owner)['members']
        except KeyError:enrolled=None
        if enrolled==target:
            # The original record barrier already observed every enrolled
            # auxiliary scope. Share its frozen generation, including content
            # changes. Four redundant global process scans prove nothing more.
            self.c.execute('DELETE FROM fm_monitor_outbox WHERE provider=? AND kind=?',(self.provider,kind))
            yield self.frame
            return
        frame=synchronize_scope(self.root,self.frame.socket_path,owner,target,self._outbox(kind),
                                lambda: self._members(kind, proof),
                                metrics=self.metrics,known_base=enrolled)
        self.c.execute('DELETE FROM fm_monitor_outbox WHERE provider=? AND kind=?',(self.provider,kind))
        try:yield frame
        finally:frame.close()

    def _source_delta(self, frame, current, previous, *, owner):
        """Return changed names, or None when this scope needs requalification."""
        if previous is None:
            return None
        if (not isinstance(previous, list) or len(previous) != 4
                or type(previous[3]) is not int or previous[3] < 0):
            raise ValueError('FinMind retained source cursor corrupt')
        if previous[:2] == current[:2]:
            return set()
        if previous[2] != current[2]:
            return None
        from stockagent.live.source_event_consumers import acknowledged_floor
        floor = acknowledged_floor(frame)
        if previous[3] < floor:
            # Previous releases could ACK the global "dates" cursor despite
            # rolling back this provider. Only the actor's committed common
            # ACK floor proves a deliberately absent prefix. A hole, corrupt
            # digest, or missing tail AFTER that floor must still fail.
            frame.delta(current[2], floor, owner=owner)
            return None
        return frame.delta(previous[2], previous[3], owner=owner).get(owner, set())

    def _changed(self,frame,kind,members):
        owner='aux:finmind:'+self.provider+':'+kind;proof=frame.owner(owner)
        previous=self.head['receipt_source' if kind=='receipts' else 'payload_source']
        current=[proof.root,proof.size,frame.head['epoch'],frame.head['sequence']]
        changed = self._source_delta(frame, current, previous, owner=owner)
        if changed is None:
            changed = set(members())
            if previous is not None:
                self.metrics['scope_reconciliations'] += 1
                if previous[2] == current[2]:
                    self.metrics['acknowledged_prefix_requalified_paths'] = (
                        self.metrics.get('acknowledged_prefix_requalified_paths', 0) + len(changed)
                    )
        self.head['receipt_source' if kind=='receipts' else 'payload_source']=current
        return changed

    def _receipt(self,path,frame):
        row=self.c.execute('SELECT body,sha256 FROM fm_date_receipts WHERE provider=? AND path=?',(self.provider,path)).fetchone()
        self.metrics['receipt_rows_read']+=bool(row)
        expected=self.receipts.get_many([path])[path]
        if row:
            if row[1]!=expected or _sha(_encode(path)+row[0])!=expected:raise ValueError('FinMind date receipt corrupt')
            previous=private_json.loads(row[0])
        else:
            if expected is not None:raise ValueError('FinMind date receipt missing')
            previous=None
        try:identity=frame.identity(path)
        except KeyError:identity=None
        if previous and previous['identity']==identity and previous['payload'] is not None:return previous['payload']
        value=dict(identity=identity,payload=None)
        if identity is not None:
            from stockagent.live.tick_inventory import _signature,_json
            try:
                if _signature(path)!=identity[:5]:raise ValueError('FinMind receipt moved before read')
                cache_key='finmind-date-receipt:'+path
                cached=self.sources.previous.get(cache_key,{})
                if cached.get('signature')==[[path,identity[:5]]] and type(cached.get('value')) is dict:
                    relative=cached['value'].get('path')
                else:
                    self.metrics['receipt_reads']+=1;relative=_json(Path(path)).get('parquet_path')
                if type(relative) is not str or not relative or '\x00' in relative or os.path.isabs(relative) or '..' in relative.split('/'):
                    raise ValueError('invalid FinMind receipt payload path')
                payload=os.path.normpath(os.path.join(self.base,relative))
                if not payload.startswith(self.base+os.sep) or _signature(path)!=identity[:5]:
                    raise ValueError('FinMind receipt moved during read')
                value['payload']=payload
                self.sources.current[cache_key]={'signature':[[path,identity[:5]]],'value':{'path':relative}}
            except (OSError,ValueError,KeyError,TypeError):pass
        body=_encode(value);digest=_sha(_encode(path)+body)
        if digest!=expected:
            self.c.execute('INSERT INTO fm_date_receipts VALUES(?,?,?,?,?) ON CONFLICT(provider,path) DO UPDATE SET body=excluded.body,sha256=excluded.sha256,pending=excluded.pending',
                           (self.provider,path,body,digest,int(value['payload'] is None)))
            self.receipts.update({path:digest})
        return value['payload']

    def _reference(self,dataset,path,n,payload):
        group=self._group(dataset);proof=group['links']
        row=self.c.execute('SELECT n,payload FROM fm_date_links WHERE provider=? AND dataset=? AND receipt=?',(self.provider,dataset,path)).fetchone()
        expected=proof.get_many([path])[path]
        if (_sha(_encode(list(row))) if row else None)!=expected:raise ValueError('FinMind date receipt link corrupt')
        if row==((n,payload) if n else None):return
        deltas=Counter()
        for value,sign in ((row,-1),((n,payload) if n else None,1)):
            if value is None:continue
            count,target=value
            if target is None:group['head']['unresolved']+=sign*count
            else:deltas[target]+=sign*count
        if group['head']['unresolved']<0:raise ValueError('negative unresolved FinMind receipts')
        if n:self.c.execute('INSERT INTO fm_date_links VALUES(?,?,?,?,?) ON CONFLICT(provider,dataset,receipt) DO UPDATE SET n=excluded.n,payload=excluded.payload',(self.provider,dataset,path,n,payload))
        else:self.c.execute('DELETE FROM fm_date_links WHERE provider=? AND dataset=? AND receipt=?',(self.provider,dataset,path))
        proof.update({path:_sha(_encode([n,payload])) if n else None})
        for target,delta in deltas.items():
            if not delta:continue
            row=self.c.execute('SELECT n FROM fm_date_payloads WHERE provider=? AND dataset=? AND path=?',(self.provider,dataset,target)).fetchone();prior=row[0] if row else 0
            expected=group['payloads'].get_many([target])[target]
            if _count(prior)!=expected:raise ValueError('FinMind payload membership corrupt')
            current=prior+delta
            if current<0:raise ValueError('negative FinMind payload membership')
            if current:self.c.execute('INSERT INTO fm_date_payloads VALUES(?,?,?,?) ON CONFLICT(provider,dataset,path) DO UPDATE SET n=excluded.n',(self.provider,dataset,target,current))
            else:self.c.execute('DELETE FROM fm_date_payloads WHERE provider=? AND dataset=? AND path=?',(self.provider,dataset,target))
            group['payloads'].update({target:_count(current)})
            if bool(prior)!=bool(current):self.changed_payloads[dataset].add(target)
            self._wanted(target,delta)

    def _wanted(self,path,delta):
        row=self.c.execute('SELECT n FROM fm_date_wanted WHERE provider=? AND path=?',(self.provider,path)).fetchone();prior=row[0] if row else 0
        if _count(prior)!=self.wanted.get_many([path])[path]:raise ValueError('FinMind desired payload corrupt')
        current=prior+delta
        if current<0:raise ValueError('negative desired FinMind payload count')
        if current:self.c.execute('INSERT INTO fm_date_wanted VALUES(?,?,?) ON CONFLICT(provider,path) DO UPDATE SET n=excluded.n',(self.provider,path,current))
        else:self.c.execute('DELETE FROM fm_date_wanted WHERE provider=? AND path=?',(self.provider,path))
        self.wanted.update({path:_count(current)})
        if bool(prior)!=bool(current):
            self.declared.update({path:MEMBER if current else None})
            self.c.execute("INSERT INTO fm_monitor_outbox VALUES(?,'payloads',?,?) ON CONFLICT(provider,kind,path) DO UPDATE SET present=excluded.present",(self.provider,path,int(bool(current))))

    def _receipt_pairs(self,active):
        pairs=set()
        for dataset in active|self.queue.changed_groups.keys():
            change=self.queue.changed_groups.get(dataset)
            first=self.head['receipt_source'] is None
            if not first and change is None:continue
            before_active=bool(change and dataset in self.queue.daily and change[0]['multi'])
            after_active=dataset in active
            if first or before_active!=after_active:
                table='fm_monitor_receipts' if after_active else 'fm_date_links';column='path' if after_active else 'receipt'
                names=[r[0] for r in self.c.execute(f'SELECT {column} FROM {table} WHERE provider=? AND dataset=?',(self.provider,dataset))]
                if after_active:
                    proof=self._queue_receipts(dataset)
                    if len(names)!=proof.size:raise ValueError('FinMind activated receipt coverage differs')
                else:proof=self._group(dataset)['links']
                for path in names:pairs.add((dataset,path))
            elif change:
                pairs.update((dataset,path) for path,n in change[2].items() if n)
        return pairs

    def update(self):
        facts=self.queue.facts();active={name for name,info in facts.items() if name in self.queue.daily and info['multi_day_partitions']}
        pairs=self._receipt_pairs(active)
        groups_by_receipt=defaultdict(set)
        for dataset,path in pairs:groups_by_receipt[path].add(dataset)
        with self._scope('receipts',self.queue.declared) as receipts:
            changed=self._changed(receipts,'receipts',lambda: self._members('receipts', self.queue.declared))
            changed.update(path for _,path in pairs)
            changed.update(r[0] for r in self.c.execute('SELECT path FROM fm_date_receipts WHERE provider=? AND pending=1',(self.provider,)))
            for path in sorted(changed):
                wanted=self.c.execute('SELECT n FROM fm_monitor_wanted WHERE provider=? AND path=?',(self.provider,path)).fetchone()
                if wanted:
                    if _count(wanted[0])!=self.queue.wanted.get_many([path])[path]:raise ValueError('FinMind receipt selection corrupt')
                    target=self._receipt(path,receipts)
                else:
                    target=None
                    self.c.execute('DELETE FROM fm_date_receipts WHERE provider=? AND path=?',(self.provider,path));self.receipts.update({path:None})
                groups=set(groups_by_receipt[path])
                groups.update(r[0] for r in self.c.execute('SELECT dataset FROM fm_monitor_receipts WHERE provider=? AND path=?',(self.provider,path)) if r[0] in active)
                for dataset in groups:
                    row=self.c.execute('SELECT n FROM fm_monitor_receipts WHERE provider=? AND dataset=? AND path=?',(self.provider,dataset,path)).fetchone()
                    n=row[0] if row and dataset in active else 0
                    proof=self._queue_receipts(dataset)
                    if _count(row[0] if row else 0)!=proof.get_many([path])[path]:raise ValueError('FinMind task receipt reference corrupt')
                    self._reference(dataset,path,n,target)
        with self._scope('payloads',self.declared) as payloads:
            changed=self._changed(payloads,'payloads',lambda: self._members('payloads', self.declared))
            for path in changed:
                for dataset, in self.c.execute('SELECT dataset FROM fm_date_payloads WHERE provider=? AND path=?',(self.provider,path)):
                    self.changed_payloads[dataset].add(path)
            result={}
            old_frame=self.census.source_frame;self.census.source_frame=payloads
            try:
                for dataset in active|self.group_cache.keys():
                    group=self._group(dataset);selected=set(self.changed_payloads[dataset]);key='finmind:'+self.provider+':'+dataset
                    date_head=self.census.index.head(key)
                    policy=_sha(_encode([POLICY,__import__('stockagent.live.bar_inventory',fromlist=['_date_member_policy'])._date_member_policy()]))
                    complete=date_head is None or date_head['policy']!=policy
                    if complete:selected.update(r[0] for r in self.c.execute('SELECT path FROM fm_date_payloads WHERE provider=? AND dataset=?',(self.provider,dataset)))
                    prior_identities = group['identities'].get_many(selected)
                    changed_identities = {}
                    for path in selected:
                        count=self.c.execute('SELECT n FROM fm_date_payloads WHERE provider=? AND dataset=? AND path=?',(self.provider,dataset,path)).fetchone()
                        n=count[0] if count else 0
                        if _count(n)!=group['payloads'].get_many([path])[path]:raise ValueError('FinMind date payload references differ')
                        try:identity=payloads.identity(path) if n else None
                        except KeyError:identity=None
                        digest = _sha(_encode(identity)) if n else None
                        if prior_identities[path] != digest:
                            changed_identities[path] = digest
                    group['identities'].update(changed_identities)
                    if not complete:
                        # Requalification compares the whole declared scope
                        # when the old event range is gone, but authenticated
                        # unchanged payloads retain their existing date proof.
                        selected = set(changed_identities)
                    root=_sha(_encode([[group[kind].root,group[kind].size] for kind in ('payloads','identities')]))
                    ready=self.census.index.lookup(key,root,policy)
                    if ready is not None and not selected:date_facts=ready
                    else:
                        selected.update(self.census.index.pending_paths(key) if date_head else [])
                        contributions={};before_pending,before_invalid=self.census.pending,self.census.invalid
                        for path in sorted(selected,key=lambda value:value.split('/')):
                            present=group['payloads'].get_many([path])[path] is not None
                            if not present:contributions[path]=None;continue
                            self.metrics['payload_paths_checked']+=1;pending=self.census.pending
                            self.census.collect([path])
                            entry=self.census.current.get(path) if pending==self.census.pending else None
                            contributions[path]=(1,entry)
                        date_facts=self.census.index.update(key,contributions,input_root=root,policy=policy,complete=complete,
                                                           cursor=[payloads.head['epoch'],payloads.head['sequence']])
                        self.census.pending,self.census.invalid=before_pending,before_invalid
                    self.census.pending+=date_facts['date_files_pending'];self.census.invalid+=date_facts['invalid_date_files']
                    unresolved=self._group(dataset)['head']['unresolved']
                    if unresolved:
                        date_facts=dict(date_facts,days=None,day_statistics_state='partial',date_files_pending=date_facts['date_files_pending']+unresolved)
                        self.census.pending+=unresolved
                    if dataset in active:result[dataset]=date_facts
            finally:self.census.source_frame=old_frame
        self._save_groups()
        self.head.update(receipts=[self.receipts.root,self.receipts.size],groups=[self.groups.root,self.groups.size],
                         wanted=[self.wanted.root,self.wanted.size],declared=[self.declared.root,self.declared.size])
        body=_encode(self.head);self.c.execute('INSERT INTO fm_date_heads VALUES(?,?,?) ON CONFLICT(provider) DO UPDATE SET body=excluded.body,sha256=excluded.sha256 WHERE fm_date_heads.sha256<>excluded.sha256',
                                             (self.provider,body,_sha(_encode(self.provider)+body)))
        return result
