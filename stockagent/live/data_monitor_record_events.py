"""Incremental canonical record inventory over authenticated source deltas.

The v4 cache remains independently fully readable. Auxiliary contribution and
ordered-bound proofs commit with it through SQLite's attached DELETE-journal
transaction. Consumer ACKs touch only the auxiliary database, so they do not
invalidate the record cache's physical generation or its public read proofs.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Mapping,MutableMapping
from datetime import UTC,datetime
import hashlib
import os
from pathlib import Path
import sqlite3
import stat
import time
from uuid import uuid4

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,install as install_map
from stockagent.live.incremental_ordered_counts import OrderedCounts,install as install_ordered
from stockagent.live.data_monitor_record_store import SparseRecordCache,_cache_location,_create

POLICY='monitor-record-contributions-v1'
APPLICATION_ID=0x53415245
_MEMBER=hashlib.sha256(b'record-member-v1').hexdigest()


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def _short(value):return hashlib.blake2b(_encode(value),digest_size=16).hexdigest()
def _row_digest(owner,body):return _sha(_encode(owner)+body)
def _header_digest(raw):return _sha(_encode([_sha(raw[0]),raw[1]])) if raw is not None else None


class RecordProofUnavailable(ValueError):pass


class _AuxProofs:
    def __init__(self,connection):self.connection=connection
    @staticmethod
    def _sql(sql):
        for name in ('incremental_proof_nodes','incremental_ordered_nodes'):
            sql=sql.replace(name,'record_events.'+name)
        return sql
    def execute(self,sql,parameters=()):return self.connection.execute(self._sql(sql),parameters)
    def executemany(self,sql,rows):return self.connection.executemany(self._sql(sql),rows)


class _Schemas(MutableMapping):
    def __init__(self,previous):self.previous=previous;self.changed={}
    def __getitem__(self,key):return self.changed[key] if key in self.changed else self.previous[key]
    def __setitem__(self,key,value):
        old=self.get(key)
        if old is not value:self.changed[key]=value
    def __delitem__(self,key):raise TypeError('schema references retire through the record owner')
    def __len__(self):return len(set(self.previous)|self.changed.keys())
    def __iter__(self):return iter(set(self.previous)|self.changed.keys())


class _LazyGroups(Mapping):
    def __init__(self,dataset,paths,cache,schemas,datasets,frame):
        self.dataset,self.paths,self.cache,self.schemas,self.datasets,self.frame=dataset,paths,cache,schemas,datasets,frame
        self.loaded=None
    def _get(self):
        if self.loaded is None:
            from stockagent.live import data_monitor_inventory as inv
            observation=inv._SourceObservation();observation.start(self.dataset)
            with inv.source_frame_scope(self.frame),inv._partition_snapshot_scope():
                result=inv._scan_feature_dataset(self.dataset,self.paths,self.cache,self.schemas,self.datasets,observation)
            self.loaded=result.by_schema
        return self.loaded
    def __getitem__(self,key):return self._get()[key]
    def __len__(self):return len(self._get())
    def __iter__(self):return iter(self._get())


class RecordEvents:
    def __init__(self,cache):
        self.cache=cache;self.connection=c=cache.connection
        path=cache.target.with_name(cache.target.name+'.events.sqlite3')
        if path.exists():
            info=path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
                raise RecordProofUnavailable('untrusted record event store')
        c.execute('ATTACH DATABASE ? AS record_events',(str(path),));os.chmod(path,0o600)
        application=c.execute('PRAGMA record_events.application_id').fetchone()[0]
        if application not in (0,APPLICATION_ID):raise RecordProofUnavailable('unknown record event store')
        if application==0:
            if c.execute('SELECT 1 FROM record_events.sqlite_schema LIMIT 1').fetchone():raise RecordProofUnavailable('unowned record event store')
            c.execute(f'PRAGMA record_events.application_id={APPLICATION_ID}')
        c.execute('PRAGMA record_events.journal_mode=DELETE');c.execute('PRAGMA record_events.synchronous=FULL')
        self.proofs=_AuxProofs(c);install_map(self.proofs);install_ordered(self.proofs)
        for sql in (
            'CREATE TABLE IF NOT EXISTS record_events.checkpoint(id INTEGER PRIMARY KEY,body BLOB,sha256 TEXT)',
            'CREATE TABLE IF NOT EXISTS record_events.owners(owner TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS record_events.files(owner TEXT,path TEXT,body BLOB,PRIMARY KEY(owner,path)) WITHOUT ROWID',
            'CREATE INDEX IF NOT EXISTS record_events.files_path ON files(path,owner)',
            'CREATE TABLE IF NOT EXISTS record_events.schema_refs(key TEXT PRIMARY KEY,n INTEGER NOT NULL) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS record_events.pending(owner TEXT,path TEXT,PRIMARY KEY(owner,path)) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS record_events.changes(seq INTEGER PRIMARY KEY,owner TEXT,path TEXT,previous TEXT,digest TEXT)',
            'CREATE TABLE IF NOT EXISTS record_events.consumers(name TEXT PRIMARY KEY,epoch TEXT,seq INTEGER) WITHOUT ROWID'):
            c.execute(sql)
        row=c.execute('SELECT body,sha256 FROM record_events.checkpoint WHERE id=1').fetchone()
        if row:
            if _sha(row[0])!=row[1]:raise RecordProofUnavailable('record checkpoint corrupt')
            self.head=private_json.loads(row[0]);self.cold=False
            if (self.head['policy']!=POLICY or cache.metadata.get('record_event_generation')!=self.head['generation']):
                raise RecordProofUnavailable('record event contract requires explicit enrollment')
        else:
            if cache.metadata.get('record_event_generation'):
                raise RecordProofUnavailable('record event checkpoint lost; explicit enrollment required')
            self.cold=True;self.head=dict(policy=POLICY,epoch=uuid4().hex,sequence=0,generation=None,
                source_epoch=None,source_sequence=0,unbound=0,owners=[None,0],headers=[None,0],schemas=[None,0],schema_counts=[None,0])
            self.head['journal_root']=_sha(self.head['epoch'].encode())
        self.owner_proof=self._map('record.owners',self.head['owners'])
        self.header_proof=self._map('record.headers',self.head['headers'])
        self.schema_proof=self._map('record.schemas',self.head['schemas'])
        self.schema_counts=self._map('record.schema-counts',self.head['schema_counts'])
        self.owner_heads={};self.changed_paths=set();self.enrolled=0
        if not self.cold:cache.file_validator=self._validate_headers;cache.schemas.owner.schema_validator=self._validate_schema

    def _map(self,name,checkpoint):return ProofMap(self.proofs,name,root=checkpoint[0],size=checkpoint[1])

    def _validate_headers(self,keys,values):
        expected=self.header_proof.get_many(keys)
        if any(_header_digest(values.get(key))!=expected[key] for key in keys):
            raise RecordProofUnavailable('record header proof differs')

    def _validate_schema(self,key,value):
        if self.schema_proof.get_many([key])[key]!=_sha(_encode(list(value))):
            raise RecordProofUnavailable('record schema proof differs')

    def owner(self,owner):
        if owner in self.owner_heads:return self.owner_heads[owner]
        row=self.connection.execute('SELECT body,sha256 FROM record_events.owners WHERE owner=?',(owner,)).fetchone()
        expected=self.owner_proof.get_many([owner])[owner]
        if row is None:
            if expected is not None:raise RecordProofUnavailable('record owner missing')
            return None
        if row[1]!=expected or _row_digest(owner,row[0])!=expected:raise RecordProofUnavailable('record owner corrupt')
        value=private_json.loads(row[0]);self.owner_heads[owner]=value
        return value

    def _save_owner(self,owner,value):
        body=_encode(value);digest=_row_digest(owner,body)
        self.connection.execute('INSERT INTO record_events.owners VALUES(?,?,?) '
            'ON CONFLICT(owner) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(owner,body,digest))
        self.owner_proof.update({owner:digest});self.owner_heads[owner]=value

    def delta(self,epoch,sequence,*,owner=None):
        if epoch!=self.head['epoch'] or type(sequence) is not int or not 0<=sequence<=self.head['sequence']:
            raise RecordProofUnavailable('record contribution cursor differs')
        result={};expected=sequence+1;chain=None
        for seq,group,path,previous,digest in self.connection.execute('SELECT seq,owner,path,previous,digest FROM record_events.changes WHERE seq>? AND seq<=? ORDER BY seq',(sequence,self.head['sequence'])):
            if seq!=expected:raise RecordProofUnavailable('record contribution journal gap')
            if (chain is not None and chain!=previous) or _sha(_encode([previous,seq,group,path]))!=digest:
                raise RecordProofUnavailable('record contribution journal digest differs')
            chain=digest
            expected+=1
            if owner is None or group==owner:result.setdefault(group,set()).add(path)
        if expected!=self.head['sequence']+1:raise RecordProofUnavailable('record contribution journal coverage lost')
        if chain is not None and chain!=self.head['journal_root']:raise RecordProofUnavailable('record journal checkpoint differs')
        return result

    def acknowledge(self,sequence):
        c=self.connection
        if c.in_transaction:raise RecordProofUnavailable('record ACK must follow publication')
        c.execute('BEGIN IMMEDIATE')
        try:
            row=c.execute('SELECT body,sha256 FROM record_events.checkpoint WHERE id=1').fetchone()
            if row is None or _sha(row[0])!=row[1]:raise RecordProofUnavailable('record ACK checkpoint changed')
            head=private_json.loads(row[0])
            if head['epoch']!=self.head['epoch'] or not 0<=sequence<=head['sequence']:raise RecordProofUnavailable('record ACK generation changed')
            c.execute("INSERT INTO record_events.consumers VALUES('features',?,?) ON CONFLICT(name) DO UPDATE SET "
                'epoch=excluded.epoch,seq=MAX(seq,excluded.seq)',(head['epoch'],sequence))
            c.execute('DELETE FROM record_events.changes WHERE seq<=?',(sequence,));c.commit()
        except BaseException:c.rollback();raise

    def _journal(self,owner,path):
        self.head['sequence']+=1
        previous=self.head['journal_root'];digest=_sha(_encode([previous,self.head['sequence'],owner,path]))
        self.connection.execute('INSERT INTO record_events.changes VALUES(?,?,?,?,?)',(self.head['sequence'],owner,path,previous,digest))
        self.head['journal_root']=digest
        self.changed_paths.add(path)

    def _contribution(self,path,identity,schemas):
        from stockagent.live import data_monitor_inventory as inv
        entry=self.cache.files.get(path)
        match=(isinstance(entry,inv._RUNTIME_MAPPING_TYPES) and entry.get('file_identity')==identity
               and not (identity is not None and len(identity)>5 and identity[5]=='invalid_partition'))
        result=dict(match=match,inspected=0,invalid=0,rows=0,incomplete=0,valid=0,
                    first=None,last=None,column=None,identity=identity,stats_key=None,pending=path in self.pending_inputs)
        if not match:return result
        info=inv._feature_stats(entry,schemas);result['valid']=int(info is not None)
        result['stats_key']=self.cache.references.get(path)
        if entry.get('error')=='invalid_parquet':result['invalid']=1;return result
        info=entry.get('stats')
        if not isinstance(info,inv._RUNTIME_MAPPING_TYPES) or not isinstance(info.get('count'),int):return result
        result.update(inspected=1,rows=info['count'])
        if info.get('first') and info.get('last'):
            result.update(first=str(info['first']),last=str(info['last']),column=str(info.get('time_column') or ''))
        elif info['count']:result['incomplete']=1
        return result

    def _apply_owner(self,owner,source,paths,identities,schemas,previous):
        c=self.connection
        if previous is None:
            self.enrolled+=1
            previous=dict(files=[None,0],members=[None,0],terms={k:None for k in ('first','last','column')},
                sums={k:0 for k in ('inspected','invalid','rows','incomplete','valid','unmatched')})
        files=self._map('record.files:'+owner,previous['files']);members=self._map('record.members:'+owner,previous['members'])
        trees={k:OrderedCounts(self.proofs,'record.'+k+':'+owner,root=previous['terms'][k]) for k in ('first','last','column')}
        expected=files.get_many(paths);changes={};membership={};terms={k:Counter() for k in trees};sums=dict(previous['sums'])
        present=source.get_many(paths) if source is not None else {p:None for p in paths}
        for path in paths:
            row=c.execute('SELECT body FROM record_events.files WHERE owner=? AND path=?',(owner,path)).fetchone()
            if (_sha(row[0]) if row else None)!=expected[path]:raise RecordProofUnavailable('record file contribution corrupt')
            old=private_json.loads(row[0]) if row else None
            new=self._contribution(path,identities[path],schemas) if present[path] is not None else None
            body=_encode(new) if new is not None else None;digest=_sha(body) if body is not None else None
            if digest==expected[path]:continue
            for value,sign in ((old,-1),(new,1)):
                if value is None:continue
                for key in ('inspected','invalid','rows','incomplete','valid'):sums[key]+=sign*value[key]
                sums['unmatched']+=sign*int(not value['match'])
                for key in trees:
                    if value[key] is not None:terms[key][value[key]]+=sign
            if new is None:
                c.execute('DELETE FROM record_events.files WHERE owner=? AND path=?',(owner,path))
                c.execute('DELETE FROM record_events.pending WHERE owner=? AND path=?',(owner,path))
            else:
                c.execute('INSERT INTO record_events.files VALUES(?,?,?) ON CONFLICT(owner,path) DO UPDATE SET body=excluded.body',(owner,path,body))
                if not new['match'] or new['pending']:
                    c.execute('INSERT OR IGNORE INTO record_events.pending VALUES(?,?)',(owner,path))
                else:c.execute('DELETE FROM record_events.pending WHERE owner=? AND path=?',(owner,path))
            changes[path]=digest;membership[path]=_MEMBER if new is not None else None;self._journal(owner,path)
        files.update(changes);members.update(membership)
        for key,tree in trees.items():tree.add_many(terms[key])
        if source is None:
            if files.size:raise RecordProofUnavailable('retired owner still has files')
            c.execute('DELETE FROM record_events.owners WHERE owner=?',(owner,));self.owner_proof.update({owner:None});return None
        if files.size!=source.size or members.size!=source.size:raise RecordProofUnavailable('record owner membership differs')
        total=source.size;inspected=sums['inspected'];counts=sums['rows'];exact=inspected==total and total>0
        first,last=trees['first'].minimum,trees['last'].maximum
        complete=not sums['incomplete'];bounds=exact and (counts==0 or complete and first is not None)
        output=dict(count=counts if exact else None,verified_partial_count=counts if inspected else None,
            first=first if exact and complete else None,last=last if exact and complete else None,
            time_column=trees['column'].minimum if trees['column'].size==1 else None,
            bounds_state='verified' if bounds else 'unavailable' if exact else 'partial',
            files_inspected=inspected,files_total=total,invalid_files=sums['invalid'],
            state='verified' if exact else 'empty' if not total else 'invalid' if sums['invalid'] else 'scanning',
            basis='Parquet footer：實際儲存列數與時間欄位 row-group min/max；不是發布或可訓練時間。')
        value=dict(input_root=source.root,files=[files.root,files.size],members=[members.root,members.size],
            terms={k:t.root for k,t in trees.items()},sums=sums,output=output)
        self._save_owner(owner,value)
        return value

    def build(self,frame,*,max_refresh_files,max_footer_refresh_seconds=None):
        from stockagent.live import data_monitor_inventory as inv
        c=self.connection;cache=self.cache;schemas=_Schemas(cache.schemas);previous=self.head.copy()
        selected=frame.selected;old_names={r[0] for r in c.execute('SELECT owner FROM record_events.owners')}
        if len(old_names)!=self.owner_proof.size:raise RecordProofUnavailable('record owner coverage differs')
        plans={};sources={};headers=set();identities={};owner_states={}
        journal=None
        for owner in old_names|selected.keys():
            old=self.owner(owner);owner_states[owner]=old
            source=frame.owner(owner) if owner in selected else None;sources[owner]=source
            pending={r[0] for r in c.execute('SELECT path FROM record_events.pending WHERE owner=?',(owner,))}
            if old is not None and source is not None and old['input_root']==source.root and not pending:continue
            if source is None:
                paths={r[0] for r in c.execute('SELECT path FROM record_events.files WHERE owner=?',(owner,))}
            elif old is None or self.head['source_epoch']!=frame.head['epoch']:
                paths={str(p) for p in selected[owner]}|{r[0] for r in c.execute('SELECT path FROM record_events.files WHERE owner=?',(owner,))}
            else:
                if journal is None:journal=frame.delta(self.head['source_epoch'],self.head['source_sequence'])
                paths=set(journal.get(owner,()))
            paths|=pending;plans[owner]=paths;headers.update(paths)
        cache.prefetch(headers)
        old_raw={p:cache.encoded_headers.get(p) for p in headers}
        old_entries={p:cache.files.get(p) for p in headers}
        refreshed=0;updates={};refreshed_schemas={};self.pending_inputs=set()
        self.footer_refresh_seconds = 0.0
        self.footer_budget_exhausted = False
        for path in sorted(headers):
            try:identity=frame.identity(path)
            except KeyError:identity=None
            identities[path]=identity
            if identity is None:continue
            entry=cache.files.get(path);info=entry.get('stats') if isinstance(entry,dict) else None
            current=(isinstance(entry,dict) and entry.get('file_identity')==identity
                and (entry.get('error')=='invalid_parquet' or isinstance(info,Mapping)
                     and info.get('schema_id') in schemas and isinstance(info.get('non_null'),list))
                and not ('/data_tw_microstructure/hft_dataset/' in path and isinstance(info,Mapping)
                         and info.get('time_column')!='snapshot_ts_ns'))
            if current:continue
            self.pending_inputs.add(path)
            if refreshed>=max_refresh_files:continue
            if (max_footer_refresh_seconds is not None and refreshed
                    and self.footer_refresh_seconds >= max_footer_refresh_seconds):
                self.footer_budget_exhausted = True
                continue
            refreshed+=1
            footer_started = time.monotonic()
            updated,_=inv._read_footer_entry(Path(path),inv._observed_stat(Path(path)),schemas,refreshed_schemas)
            self.footer_refresh_seconds += time.monotonic() - footer_started
            if updated is not None:updates[path]=updated;self.pending_inputs.discard(path)
        if updates:cache.write_files(updates)
        if schemas.changed:cache.write_schemas(schemas.changed)
        for owner,paths in plans.items():
            self._apply_owner(owner,sources[owner],paths,identities,schemas,owner_states[owner])
        orphan=[]
        for path in headers:
            if not c.execute('SELECT 1 FROM record_events.files WHERE path=? LIMIT 1',(path,)).fetchone():orphan.append(path)
        if orphan:cache.write_files(dict.fromkeys(orphan))
        if self.cold:
            # One baseline census removes legacy private-cache leftovers. A
            # normal update only checks changed paths through the reverse index.
            leftovers=c.execute('SELECT f.path,f.stats_key FROM main.files f WHERE NOT EXISTS '
                '(SELECT 1 FROM record_events.files r WHERE r.path=f.path)').fetchall()
            c.executemany('DELETE FROM main.files WHERE path=?',((p,) for p,_ in leftovers))
            c.executemany('DELETE FROM main.footer_stats WHERE key=? AND NOT EXISTS(SELECT 1 FROM main.files WHERE stats_key=?)',
                          ((k,k) for _,k in leftovers if k is not None))
        proofs=self.header_proof.get_many(headers);file_updates={};schema_deltas=Counter()
        for path in headers:
            raw=cache.encoded_headers.get(path);digest=_header_digest(raw)
            if proofs[path]==digest:continue
            old=old_entries[path] if proofs[path] is not None else None
            new=cache.files.get(path)
            for value,sign in ((old,-1),(new,1)):
                if value is None:continue
                info=value.get('stats');key=info.get('schema_id') if isinstance(info,dict) else None
                if type(key) is str:schema_deltas[key]+=sign
                self.head['unbound']+=sign*int(not inv._valid_source_identity(value.get('file_identity')))
            file_updates[path]=digest
        self.header_proof.update(file_updates)
        retired_schemas={}
        expected_counts=self.schema_counts.get_many(schema_deltas);count_updates={}
        for key,delta in schema_deltas.items():
            if not delta:continue
            row=c.execute('SELECT n FROM record_events.schema_refs WHERE key=?',(key,)).fetchone()
            if (_sha(_encode(row[0])) if row else None)!=expected_counts[key]:raise RecordProofUnavailable('record schema reference proof differs')
            n=(row[0] if row else 0)+delta
            if n<0:raise RecordProofUnavailable('negative record schema reference count')
            if n:c.execute('INSERT INTO record_events.schema_refs VALUES(?,?) ON CONFLICT(key) DO UPDATE SET n=excluded.n',(key,n))
            else:
                c.execute('DELETE FROM record_events.schema_refs WHERE key=?',(key,));retired_schemas[key]=None
            count_updates[key]=_sha(_encode(n)) if n else None
        self.schema_counts.update(count_updates)
        if retired_schemas:cache.write_schemas(retired_schemas)
        schema_changes={key:_sha(_encode(list(value))) for key,value in cache.schemas.loaded.items() if key not in retired_schemas}
        schema_changes.update(retired_schemas);self.schema_proof.update(schema_changes)
        if self.cold:
            c.execute("DELETE FROM main.sections WHERE section='schemas' AND NOT EXISTS "
                '(SELECT 1 FROM record_events.schema_refs r WHERE r.key=main.sections.key)')
        outputs={owner:self.owner(owner)['output'] for owner in selected}
        inv._record_rollups(outputs)
        roots=[(owner,frame.owner(owner).root,frame.owner(owner).size) for owner in sorted(selected)]
        source_root=_short(['source-observation-events-v1',roots])
        members={owner:_short(['record-members-v2',self.owner(owner)['members']]) for owner in selected}
        matches=all(not self.owner(owner)['sums']['unmatched'] for owner in selected)
        changed=set(plans);data_changed=(self.cold or bool(self.changed_paths) or cache.metadata.get('source_observation_root')!=source_root)
        if data_changed:self.head['generation']=uuid4().hex
        payload={k:v for k,v in cache.metadata.items() if k not in ('files','schemas','datasets','dataset_memberships')}
        payload.update(version=inv.INVENTORY_VERSION,files=cache.files,schemas=cache.schemas,datasets=outputs,
            selection_membership=inv._membership_root(members),dataset_membership_version=2,dataset_memberships=members,
            source_observation_policy='source-observation-events-v1',source_observation_root=source_root,
            source_observation_matches_cache=matches,recently_refreshed_files=list(updates),
            feature_revision=uuid4().hex if data_changed else cache.metadata['feature_revision'],
            record_event_generation=self.head['generation'])
        if data_changed:cache.write_metadata(payload)
        self.head.update(source_epoch=frame.head['epoch'],source_sequence=frame.head['sequence'],
            owners=[self.owner_proof.root,self.owner_proof.size],headers=[self.header_proof.root,self.header_proof.size],
            schemas=[self.schema_proof.root,self.schema_proof.size],schema_counts=[self.schema_counts.root,self.schema_counts.size])
        body=_encode(self.head);c.execute('INSERT INTO record_events.checkpoint VALUES(1,?,?) '
            'ON CONFLICT(id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(body,_sha(body)))
        cache.file_count=self.header_proof.size
        return payload,refreshed,changed,matches,data_changed


def _quick(cache_path,payload,frame,files,*,pending=False):
    from stockagent.live import data_monitor_inventory as inv
    if not payload['source_observation_matches_cache'] or pending:return
    value=dict(version=inv.FAST_INDEX_VERSION,inventory_version=inv.INVENTORY_VERSION,
        cache_signature=inv._cache_signature(cache_path),selection_fingerprint=payload['source_observation_root'],
        datasets=payload['datasets'],cached_files=files,identity_unbound_files=0,
        feature_revision=payload['feature_revision'],source_observation_root=payload['source_observation_root'],
        source_observation_matches_cache=True,source_event_frame=inv.source_frame_binding(frame),
        record_event_policy=POLICY,
        preflight_policy='continuous-record-contributions-v1',preflight_file_hints=[])
    value['checksum']=inv._quick_index_checksum(value)
    from downloader.artifact_io import atomic_write_bytes
    atomic_write_bytes(inv._quick_index_path(cache_path),private_json.dumps(value))


def build_record_events(root,*,snapshot,max_refresh_files,capture_features,max_footer_refresh_seconds=None):
    from stockagent.live import data_monitor_inventory as inv
    root=Path(root);frame=snapshot.source_frame if snapshot else inv._SOURCE_EVENT_FRAME.get()
    if frame is None:raise RecordProofUnavailable('incremental headers require a source event frame')
    cache_path=root/'artifacts/live/data_monitor/record_inventory_cache.json'
    try:_,version=_cache_location(cache_path)
    except FileNotFoundError:version=0
    cold_start=time.perf_counter();bootstrap_ms=0.
    if version!=4:
        warm=inv.InventorySnapshot(root,source_frame=frame)
        bootstrap_files = 0 if max_footer_refresh_seconds is not None else max_refresh_files
        inv._build_record_inventory_unlocked(root,refresh=True,max_refresh_files=bootstrap_files,snapshot=warm,
            incremental_store=True,incremental_metadata=True,incremental_stats=True,incremental_schemas=True)
        _,version=_cache_location(cache_path)
        if version!=4:_create(cache_path,warm.payload,version=4)
        bootstrap_ms=(time.perf_counter()-cold_start)*1000
    before=inv._cache_signature(cache_path);cache=SparseRecordCache(cache_path)
    try:
        events=RecordEvents(cache);c=cache.connection;c.execute('BEGIN IMMEDIATE')
        payload,refreshed,changed,matches,data_changed=events.build(
            frame,max_refresh_files=max_refresh_files,max_footer_refresh_seconds=max_footer_refresh_seconds,
        )
        c.commit();cache.seal()
        cache.metadata=payload;cache.events=events
        pending=c.execute('SELECT 1 FROM record_events.pending LIMIT 1').fetchone() is not None
        _quick(cache_path,payload,frame,events.header_proof.size,pending=pending)
        if snapshot is not None:
            snapshot.payload=payload;snapshot.selected=frame.selected;snapshot.record_frame=cache
            snapshot.previous_cache_signature=before;snapshot.cache_signature=inv._cache_signature(cache_path)
            snapshot.changed_dataset_ids=frozenset(changed);snapshot.previous_payload=None
            snapshot.changed_paths=frozenset(events.changed_paths);snapshot.verified_features=None;snapshot.unchanged_selection=None
            if capture_features and matches:
                datasets=[]
                for owner,paths in frame.selected.items():
                    head=events.owner(owner)
                    datasets.append(inv.FeatureDataset(owner,len(paths),head['sums']['valid'],
                        _short(['source-owner-events-v1',owner,frame.owner(owner).root]),
                        _LazyGroups(owner,paths,cache.files,cache.schemas,payload['datasets'],frame),cache.schemas,head['output'],head['files'][0]))
                snapshot.verified_features=inv._VerifiedFeatures(payload,frame.selected,snapshot.cache_signature,
                    payload['feature_revision'],payload['source_observation_root'],True,tuple(datasets),
                    datetime.fromtimestamp(frame.head['observed_at_ns']/1e9,UTC).isoformat(),0.)
        audit=dict(cache.metrics,enrolled_owners=events.enrolled,changed_paths=len(events.changed_paths),
            record_sequence=events.head['sequence'],footer_refresh_seconds=round(events.footer_refresh_seconds,3),
            footer_budget_exhausted=events.footer_budget_exhausted)
        return dict(datasets=payload['datasets'],refreshed_files=refreshed,identity_rechecked_files=0,
            cached_files=events.header_proof.size,identity_unbound_files=events.head['unbound'],
            feature_revision=payload['feature_revision'],source_observation_root=payload['source_observation_root'],
            source_observation_matches_cache=matches,fast_index_hit=False,changed_dataset_ids=sorted(changed),
            cache_payload_reused=not data_changed,event_record_audit=audit,
            cache_encoding_observation=dict(backend='sqlite_interned_v4_events',files_total=events.header_proof.size,
                store_rebuilt=False,footer_refresh_seconds=audit['footer_refresh_seconds'],
                footer_budget_exhausted=audit['footer_budget_exhausted'],**cache.metrics),
            timing_ms=dict(bootstrap=bootstrap_ms,cache_decode=0.,discover=0.,signature_scan=0.,
                           aggregate_and_persist=(time.perf_counter()-cold_start)*1000,cache_encode=0.,cache_write=0.))
    except BaseException:cache.connection.rollback();cache.close();raise


def prepare_snapshot(root,snapshot):
    """Load a sparse publication frame after a quick hit or interrupted publish."""
    from stockagent.live import data_monitor_inventory as inv
    frame=snapshot.source_frame
    if frame is None:raise RecordProofUnavailable('sparse feature recovery requires a source frame')
    path=Path(root)/'artifacts/live/data_monitor/record_inventory_cache.json'
    if inv._cache_signature(path)!=snapshot.cache_signature:raise inv.SourceRevisionChanged('record generation moved before sparse read')
    cache=SparseRecordCache(path)
    try:
        events=RecordEvents(cache);cache.events=events;payload=cache.metadata
        datasets=[]
        for owner,paths in frame.selected.items():
            head=events.owner(owner)
            if head is None or head['input_root']!=frame.owner(owner).root or head['sums']['unmatched']:
                raise inv.SourceRevisionChanged('sparse record owner does not match source frame')
            datasets.append(inv.FeatureDataset(owner,len(paths),head['sums']['valid'],
                _short(['source-owner-events-v1',owner,frame.owner(owner).root]),
                _LazyGroups(owner,paths,cache.files,cache.schemas,payload['datasets'],frame),cache.schemas,head['output'],head['files'][0]))
        expected={owner:events.owner(owner)['output'] for owner in frame.selected}
        inv._record_rollups(expected)
        root_value=_short(['source-observation-events-v1',[(owner,frame.owner(owner).root,frame.owner(owner).size) for owner in sorted(frame.selected)]])
        if expected!=payload['datasets'] or root_value!=payload.get('source_observation_root'):
            raise inv.SourceRevisionChanged('record metadata differs from authenticated owner heads')
        snapshot.payload=payload;snapshot.selected=frame.selected;snapshot.record_frame=cache
        snapshot.verified_features=inv._VerifiedFeatures(payload,frame.selected,snapshot.cache_signature,
            payload['feature_revision'],payload['source_observation_root'],True,tuple(datasets),
            datetime.fromtimestamp(frame.head['observed_at_ns']/1e9,UTC).isoformat(),0.)
    except BaseException:cache.close();raise
