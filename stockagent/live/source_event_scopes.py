"""Explicit auxiliary file scopes for existing canonical monitor consumers.

Scope membership comes from the owning SQL contribution index, not a provider
directory crawl. The observer proves actual file identities and membership
separately; a declared missing receipt remains missing, never verified empty.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap


MEMBER=hashlib.sha256(b'source-declared-member-v1').hexdigest()


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def _digest(owner,body):return _sha(_encode(owner)+body)


def scope_prefix(owner,repository):
    if type(owner) is not str or type(repository) is not str:raise ValueError('unknown auxiliary source owner')
    parts=owner.split(':');root=Path(repository)
    if len(parts)==4 and parts[:2]==['aux','finmind'] and parts[2] in ('sponsor','complement') and parts[3] in ('receipts','payloads'):
        return root/'data_finmind'/parts[2]
    if owner=='aux:openbb:l1:derivatives':return root/'data_openBB/compact_l1'
    raise ValueError('unknown auxiliary source owner')


def _valid_path(path,prefix):
    return (type(path) is str and '\x00' not in path and path==str(Path(path)) and Path(path).is_absolute()
            and '..' not in Path(path).parts and path.startswith(str(prefix)+os.sep))


class SourceScopes:
    def __init__(self,observer,previous):
        self.observer=observer;self.connection=c=observer.connection
        c.execute('CREATE TABLE IF NOT EXISTS source_scope_heads(owner TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID')
        c.execute('CREATE TABLE IF NOT EXISTS source_scope_members(owner TEXT,path TEXT,PRIMARY KEY(owner,path)) WITHOUT ROWID')
        c.execute('CREATE INDEX IF NOT EXISTS source_scope_path ON source_scope_members(path,owner)')
        root,n=(previous or {}).get('scopes',[None,0]);self.catalog=ProofMap(c,'source.scopes',root=root,size=n,storage='zlib')
        rows=c.execute('SELECT owner,body,sha256 FROM source_scope_heads').fetchall()
        if len(rows)!=n:raise ValueError('source scope catalog coverage differs')
        expected=self.catalog.get_many([r[0] for r in rows]);self.metadata={};self.maps={}
        repository=(previous or {}).get('repository')
        for owner,body,digest in rows:
            if _digest(owner,body)!=digest or digest!=expected[owner]:raise ValueError('source scope metadata corrupt')
            value=private_json.loads(body)
            if value['prefix']!=str(scope_prefix(owner,repository)):raise ValueError('source scope prefix differs')
            self.metadata[owner]=value
            self.maps[owner]=ProofMap(c,'source.declared:'+owner,root=value['members'][0],size=value['members'][1],storage='zlib')
        self._prefixes=frozenset(Path(value['prefix']) for value in self.metadata.values())

    @property
    def names(self):return sorted(self.metadata)
    @property
    def prefixes(self):return self._prefixes
    @property
    def checkpoint(self):return [self.catalog.root,self.catalog.size]

    def members(self,owner):
        proof=self.maps[owner];count=0;cursor=self.connection.execute('SELECT path FROM source_scope_members WHERE owner=? ORDER BY path',(owner,))
        while rows:=cursor.fetchmany(400):
            paths=[r[0] for r in rows];expected=proof.get_many(paths)
            for path in paths:
                if expected[path]!=MEMBER or not _valid_path(path,Path(self.metadata[owner]['prefix'])):
                    raise ValueError('source declaration corrupt')
                count+=1;yield path
        if count!=proof.size:raise ValueError('source declaration coverage lost')
        proof.release_cache()

    def contains(self,owner,path):
        return self.connection.execute('SELECT 1 FROM source_scope_members WHERE owner=? AND path=?',(owner,str(path))).fetchone() is not None

    def owners_for(self,path):
        value=str(path)
        if not any(value.startswith(str(prefix)+os.sep) for prefix in self.prefixes):return []
        return [r[0] for r in self.connection.execute('SELECT owner FROM source_scope_members WHERE path=? '
            "UNION SELECT owner FROM source_files WHERE path=? AND owner LIKE 'aux:%'",(value,value))]

    def under(self,directory):
        path=str(directory);prefix=path+os.sep
        if not any(path==str(p) or path.startswith(str(p)+os.sep) or str(p).startswith(prefix) for p in self.prefixes):return []
        return [r[0] for r in self.connection.execute('SELECT DISTINCT path FROM source_scope_members WHERE path>=? AND path<?',(prefix,prefix+'\U0010ffff'))]

    def watch_path(self,path,*,directories=None):
        observer=self.observer
        def watch_directory(directory):
            name=str(directory)
            if directories is not None and name in directories:return
            while not directory.is_dir() and directory!=directory.parent:directory=directory.parent
            observer._watch(directory,'dir')
            if directories is not None:directories.add(name)
        watch_directory(Path(path).parent);observer._watch(path,'file')
        for prefix in self.prefixes:
            if str(path).startswith(str(prefix)+os.sep):
                watch_directory(prefix)

    def directory_change(self,directory,paths):
        for path in self.under(directory):self.watch_path(path);paths.add(path)

    def validate_update(self,owner,changes,base):
        prefix=scope_prefix(owner,self.observer.head.get('repository'))
        if type(changes) is not dict or any(type(value) is not bool or not _valid_path(path,prefix) for path,value in changes.items()):
            raise ValueError('invalid declared source path')
        previous=self.metadata.get(owner)
        if previous is not None and base!=previous['members'] or previous is None and base is not None:
            raise ValueError('source declaration base changed')
        return prefix

    def update(self,owner,changes,prefix):
        c=self.connection;observer=self.observer
        if owner not in self.metadata:
            self.metadata[owner]=dict(prefix=str(prefix),members=[None,0])
            self._prefixes=self._prefixes|{prefix}
            self.maps[owner]=ProofMap(c,'source.declared:'+owner,storage='zlib')
            actual=ProofMap(c,'source.files:'+owner,storage='zlib');observer.owner_states[owner]=actual
            digest=_sha(_encode([actual.root,0]));c.execute('INSERT INTO source_owners VALUES(?,?,?,?)',(owner,actual.root,0,digest))
            observer.owner_proof.update({owner:digest})
        proof=self.maps[owner];expected=proof.get_many(changes);updates={};directories=set()
        for path,present in changes.items():
            row=c.execute('SELECT 1 FROM source_scope_members WHERE owner=? AND path=?',(owner,path)).fetchone()
            if (MEMBER if row else None)!=expected[path]:raise ValueError('source declared member differs')
            digest=MEMBER if present else None
            if digest==expected[path]:continue
            if present:
                c.execute('INSERT INTO source_scope_members VALUES(?,?)',(owner,path));self.watch_path(path,directories=directories)
            else:c.execute('DELETE FROM source_scope_members WHERE owner=? AND path=?',(owner,path))
            updates[path]=digest;observer.pending_paths.add(path)
        proof.update(updates);value=dict(prefix=str(prefix),members=[proof.root,proof.size])
        body=_encode(value);digest=_digest(owner,body)
        c.execute('INSERT INTO source_scope_heads VALUES(?,?,?) ON CONFLICT(owner) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(owner,body,digest))
        self.catalog.update({owner:digest});self.metadata[owner]=value
        watched=observer.watch_identities.get(('dir',str(prefix)))
        observer.scope_root_identities.setdefault(str(prefix),list(watched) if watched else None)
        observer.head['auxiliary_owners']=self.names
        observer.head['owner_order']=[r.owner for r in observer.rules]+self.names
        observer.head['scopes']=self.checkpoint
        observer.head.update(valid=False,reason='scope enrollment pending consumer barrier')
        return value

    def enroll_stream(self,owner,prefix,chunks,target):
        """One atomic initial declaration, with uncommitted progress only.

        Transport chunks do not publish intermediate Merkle roots. Every
        member is still validated/watched; the final declared root must equal
        the consumer's already committed proof before this owner commits.
        """
        if owner in self.metadata:raise ValueError('initial scope stream requires a new declaration')
        c=self.connection;observer=self.observer
        self.update(owner,{},prefix)
        proof=self.maps[owner];updates={};directories=set()
        for members in chunks:
            if type(members) is not list or any(not _valid_path(path,prefix) or path in updates for path in members):
                raise ValueError('invalid or duplicate streamed source member')
            if len(set(members))!=len(members) or len(updates)+len(members)>target[1]:
                raise ValueError('streamed source cardinality differs')
            c.executemany('INSERT INTO source_scope_members VALUES(?,?)',((owner,path) for path in members))
            for path in members:
                self.watch_path(path,directories=directories);updates[path]=MEMBER
                # The empty declaration preceded its first watch. Bind the
                # first watched identity once, rather than retaining None and
                # forcing an additional complete scope census at the barrier.
                if observer.scope_root_identities.get(str(prefix)) is None:
                    watched=observer.watch_identities.get(('dir',str(prefix)))
                    if watched:observer.scope_root_identities[str(prefix)]=list(watched)
            observer.pending_paths.update(members)
        proof.update(updates)
        if [proof.root,proof.size]!=target:raise ValueError('streamed source declaration root differs')
        # The ordinary publisher also binds catalog, owner order and prefix.
        # No rows change here; it publishes the one completed root.
        return self.update(owner,{},prefix)

    def release_caches(self):
        self.catalog.release_cache()
        for proof in self.maps.values():proof.release_cache()


def read_scope(frame,owner):
    if owner not in frame.head.get('auxiliary_owners',[]):raise KeyError(owner)
    row=frame.connection.execute('SELECT body,sha256 FROM source_scope_heads WHERE owner=?',(owner,)).fetchone()
    root,n=frame.head['scopes'];proof=ProofMap(frame.connection,'source.scopes',root=root,size=n)
    expected=proof.get_many([owner])[owner]
    if row is None or row[1]!=expected or _digest(owner,row[0])!=expected:raise ValueError('source scope proof differs')
    value=private_json.loads(row[0])
    if value['prefix']!=str(scope_prefix(owner,frame.head['repository'])):raise ValueError('source scope namespace differs')
    return value


def declared_members(frame,owner):
    """Explicit recovery of this one declaration, never a source tree crawl."""
    value=read_scope(frame,owner);root,n=value['members']
    proof=ProofMap(frame.connection,'source.declared:'+owner,root=root,size=n)
    paths=[row[0] for row in frame.connection.execute('SELECT path FROM source_scope_members WHERE owner=? ORDER BY path',(owner,))]
    if len(paths)!=n or any(item!=MEMBER for item in proof.get_many(paths).values()):
        raise ValueError('source declaration membership lost')
    return paths


_UNKNOWN_BASE=object()


def synchronize_scope(root,socket_path,owner,target,changes,members,*,metrics=None,known_base=_UNKNOWN_BASE):
    """Deliver a durable consumer outbox, including interrupted delivery recovery.

    Normal updates send changed names only. An unknown partial delivery or first
    enrollment reconciles this explicit SQL-owned declaration once. A fresh
    barrier also covers content changes without any membership mutation.
    """
    from stockagent.live.source_event_index import SourceFrame,SourceProofUnavailable
    metrics=metrics if metrics is not None else {}
    metrics.setdefault('scope_reconciliations',0);metrics.setdefault('scope_names_sent',0)
    streamed=False
    frame=SourceFrame.live(root,socket_path) if known_base is _UNKNOWN_BASE else None
    def info():
        try:return frame.scope_info(owner)['members']
        except KeyError:return None
    try:
        base=info() if frame is not None else known_base
        if base==list(target) and frame is not None:return frame
        pending=dict(changes)
        if base is None and not pending:pending=dict.fromkeys(members(),True)
        if pending or base is None:
            if frame is not None:frame.close();frame=None
            items=list(pending.items())
            try:
                if base is None and len(items)>1000 and all(present for path,present in items):
                    reply=SourceFrame.subscribe_stream(root,socket_path,owner,[path for path,present in items],target)
                    base=reply['scope']['members'];metrics['scope_names_sent']+=len(items);metrics['atomic_enrollment_streams']=1
                    streamed=True
                else:
                    for start in range(0,max(len(items),1),1000):
                        batch=dict(items[start:start+1000])
                        reply=SourceFrame.request(root,socket_path,dict(op='subscribe',owner=owner,changes=batch,base=base))
                        base=reply['scope']['members'];metrics['scope_names_sent']+=len(batch)
            except SourceProofUnavailable as error:
                # Another accepted outbox may precede a rolled-back private
                # commit. Refresh this declaration, then reconcile its names
                # below. Other proof failures remain errors.
                if 'source declaration base changed' not in str(error):raise
                metrics['scope_base_refreshes']=metrics.get('scope_base_refreshes',0)+1
            if frame is not None:frame.close()
            frame=SourceFrame.live(root,socket_path,progress=True) if streamed else SourceFrame.live(root,socket_path);base=info()
        if frame is None:frame=SourceFrame.live(root,socket_path);base=info()
        if base!=list(target):
            # The actor may have committed an earlier outbox whose private
            # transaction did not commit. Reconcile exact declaration names.
            desired=set(members());actual=set(declared_members(frame,owner))
            pending={**dict.fromkeys(actual-desired,False),**dict.fromkeys(desired-actual,True)}
            metrics['scope_reconciliations']+=1
            items=list(pending.items())
            for start in range(0,len(items),1000):
                batch=dict(items[start:start+1000])
                reply=SourceFrame.request(root,socket_path,dict(op='subscribe',owner=owner,changes=batch,base=base))
                base=reply['scope']['members'];metrics['scope_names_sent']+=len(batch)
            frame.close();frame=SourceFrame.live(root,socket_path);base=info()
        if base!=list(target):raise ValueError('source declaration differs after delivery')
        return frame
    except BaseException:
        if frame is not None:frame.close()
        raise
