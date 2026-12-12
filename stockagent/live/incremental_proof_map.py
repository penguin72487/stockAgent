"""Transactional authenticated radix maps for replaceable local projections.

Only visited paths and collision buckets are read. Parent hashes bind exact
key/value digests, routing, namespace and subtree cardinality. A small bucket
splits when it grows; hash collisions retain full keys and never lose values.
The caller owns the SQLite transaction and the trusted root/checkpoint.
"""
from __future__ import annotations

import hashlib
import json
import re
import zlib


ABI='authenticated-radix-map-v1'
MIN_DEPTH=3
BUCKET_SIZE=64
HEX='0123456789abcdef'
_STORAGE_MAGIC=b'\x89PZ\x01'


class ProofError(ValueError):
    pass


def address(key):
    return hashlib.sha256(key.encode('utf-8')).hexdigest()


def install(connection):
    connection.execute('''CREATE TABLE IF NOT EXISTS incremental_proof_nodes(
        namespace TEXT NOT NULL,prefix TEXT NOT NULL,body BLOB NOT NULL,
        digest TEXT NOT NULL,size INTEGER NOT NULL,
        PRIMARY KEY(namespace,prefix)) WITHOUT ROWID''')


def _encode(value):
    return json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def _valid_digest(value):
    return type(value) is str and re.fullmatch('[0-9a-f]{64}',value) is not None


def _storage_body(body,storage):
    if storage=='json' or len(body)<256:return body
    compressed=_STORAGE_MAGIC+len(body).to_bytes(4,'little')+zlib.compress(body,1)
    return compressed if len(compressed)<len(body) else body


def canonical_node_body(body):
    """Decode a physical representation, preserving the original digest ABI."""
    if not body.startswith(_STORAGE_MAGIC):return body
    try:
        if len(body)<9:raise ValueError('truncated node storage')
        length=int.from_bytes(body[4:8],'little');codec=zlib.decompressobj()
        decoded=codec.decompress(body[8:],length+1)
        if len(decoded)!=length or not codec.eof or codec.unused_data or codec.unconsumed_tail:
            raise ValueError('node storage length or trailing data differs')
        return decoded
    except (zlib.error,ValueError,OverflowError) as error:
        raise ProofError('invalid compressed proof storage') from error


class ProofMap:
    def __init__(self,connection,namespace,*,root=None,size=0,route='sha256',storage='json'):
        if type(namespace) is not str or type(size) is not int or size<0:
            raise ProofError('invalid proof map identity')
        self.connection,self.namespace=connection,namespace
        if route not in ('sha256','digest_or_sha256'):raise ProofError('unknown key routing')
        if storage not in ('json','zlib'):raise ProofError('unknown node storage')
        self.storage=storage
        self.route=route
        self._cache={}
        self._dirty={}
        self.metrics=dict(nodes_read=0,leaf_entries_read=0,nodes_written=0)
        empty=self._digest('',_encode(['l',[]]))
        self.root,self.size=(empty if root is None else root),size
        if not _valid_digest(self.root) or (size==0 and self.root!=empty):
            raise ProofError('invalid proof map root')

    def _digest(self,prefix,body):
        namespace=self.namespace.encode()
        abi=ABI.encode()+(b':digest-keys' if self.route=='digest_or_sha256' else b'')
        return hashlib.sha256(abi+len(namespace).to_bytes(8,'little')+namespace+
            len(prefix).to_bytes(2,'little')+prefix.encode()+body).hexdigest()

    def _address(self,key):
        return key if self.route=='digest_or_sha256' and _valid_digest(key) else address(key)

    def release_cache(self):
        """Release reconstructible node objects after the caller's batch."""
        if self._dirty:raise ProofError('cannot release unflushed proof nodes')
        self._cache.clear()

    def _load(self,prefix,digest,size):
        if not size:
            return 'l',{}
        cached=self._cache.get(prefix)
        if cached is not None:
            if cached[:2]!=(digest,size):
                raise ProofError('proof map cached path changed')
            return cached[2:]
        row=self.connection.execute('SELECT body,digest,size FROM incremental_proof_nodes '
            'WHERE namespace=? AND prefix=?',(self.namespace,prefix)).fetchone()
        self.metrics['nodes_read']+=1
        if row is None or type(row[0]) is not bytes or row[1:]!=(digest,size):
            raise ProofError('proof map node missing or corrupt')
        body=canonical_node_body(row[0])
        if self._digest(prefix,body)!=digest:raise ProofError('proof map node missing or corrupt')
        try:
            node=json.loads(body)
            if type(node) is not list or len(node)!=2 or node[0] not in ('b','l') or type(node[1]) is not list:
                raise ValueError('node shape')
            kind,items=node
            if kind=='l':
                if any(type(item) is not list or len(item)!=2 or type(item[0]) is not str
                       or not _valid_digest(item[1]) or not self._address(item[0]).startswith(prefix) for item in items):
                    raise ValueError('leaf shape')
                if items!=sorted(items) or len({item[0] for item in items})!=len(items) or len(items)!=size:
                    raise ValueError('leaf membership')
                parsed=dict(items)
                self.metrics['leaf_entries_read']+=len(items)
            else:
                if (len(prefix)>=64 or not items or any(type(item) is not list or len(item)!=3
                        or item[0] not in HEX or len(item[0])!=1 or not _valid_digest(item[1])
                        or type(item[2]) is not int or item[2]<=0 for item in items)):
                    raise ValueError('branch shape')
                if items!=sorted(items) or len({item[0] for item in items})!=len(items) or sum(item[2] for item in items)!=size:
                    raise ValueError('branch membership')
                parsed={edge:(child,n) for edge,child,n in items}
        except (ValueError,TypeError,KeyError,IndexError,UnicodeError) as error:
            raise ProofError('invalid proof map encoding') from error
        self._cache[prefix]=(digest,size,kind,parsed)
        return kind,parsed

    def get_many(self,keys):
        keys=list(dict.fromkeys(keys))
        if any(type(key) is not str for key in keys):
            raise ProofError('invalid proof map key')
        result={}
        def visit(prefix,digest,size,selected):
            kind,items=self._load(prefix,digest,size)
            if kind=='l':
                result.update((key,items.get(key)) for key in selected)
                return
            groups={}
            for key in selected:
                groups.setdefault(self._address(key)[len(prefix)],[]).append(key)
            for edge,names in groups.items():
                child,n=items.get(edge,(None,0))
                visit(prefix+edge,child,n,names)
        if keys:visit('',self.root,self.size,keys)
        return result

    def _store(self,prefix,kind,items):
        entries=sorted(items.items()) if kind=='l' else [[edge,*items[edge]] for edge in sorted(items)]
        size=len(items) if kind=='l' else sum(n for _,n in items.values())
        body=_encode([kind,entries]);digest=self._digest(prefix,body)
        self._dirty[prefix]=(body,digest,size)
        self._cache[prefix]=(digest,size,kind,items)
        return digest,size

    def _make(self,prefix,items):
        if not items:
            self._dirty[prefix]=None;self._cache.pop(prefix,None)
            return None,0
        if len(prefix)>=64 or len(prefix)>=MIN_DEPTH and len(items)<=BUCKET_SIZE:
            return self._store(prefix,'l',items)
        groups={}
        for key,value in items.items():
            groups.setdefault(self._address(key)[len(prefix)],{})[key]=value
        children={edge:self._make(prefix+edge,group) for edge,group in groups.items()}
        return self._store(prefix,'b',children)

    def _change(self,prefix,digest,size,changes):
        kind,old=self._load(prefix,digest,size)
        if kind=='l':
            items=dict(old)
            for key,value in changes.items():
                if value is None:items.pop(key,None)
                else:items[key]=value
            return self._make(prefix,items)
        children=dict(old);groups={}
        for key,value in changes.items():
            groups.setdefault(self._address(key)[len(prefix)],{})[key]=value
        for edge,group in groups.items():
            child,n=self._change(prefix+edge,*children.get(edge,(None,0)),group)
            if n:children[edge]=(child,n)
            else:children.pop(edge,None)
        if not children:
            self._dirty[prefix]=None;self._cache.pop(prefix,None)
            return None,0
        return self._store(prefix,'b',children)

    def update(self,changes):
        if any(type(k) is not str or v is not None and not _valid_digest(v) for k,v in changes.items()):
            raise ProofError('invalid proof map value')
        if not changes:return
        self._dirty={}
        root,size=self._change('',self.root,self.size,changes)
        removed=[(self.namespace,prefix) for prefix,value in self._dirty.items() if value is None]
        rows=[(self.namespace,prefix,_storage_body(value[0],self.storage),*value[1:]) for prefix,value in sorted(self._dirty.items()) if value is not None]
        self.connection.executemany('DELETE FROM incremental_proof_nodes WHERE namespace=? AND prefix=?',removed)
        self.connection.executemany('INSERT INTO incremental_proof_nodes VALUES(?,?,?,?,?) '
            'ON CONFLICT(namespace,prefix) DO UPDATE SET body=excluded.body,digest=excluded.digest,size=excluded.size',rows)
        self.metrics['nodes_written']+=len(rows)+len(removed)
        self.root=root if size else self._digest('',_encode(['l',[]]))
        self.size=size
        self._dirty={}

    def seed_sorted(self,rows):
        """First enrollment with bounded working memory, sorted by route prefix.

        Existing SQL stores can order by their persisted short route prefix.
        One collision bucket is built at a time; the caller's transaction
        publishes every leaf and the final root together.
        """
        if self.size:raise ProofError('bulk seed requires an empty map')
        children={};prefix=None;bucket={}
        def flush():
            if prefix is None:return
            children[prefix]=self._make(prefix,bucket)
            rows=[(self.namespace,p,_storage_body(value[0],self.storage),*value[1:]) for p,value in sorted(self._dirty.items()) if value is not None]
            self.connection.executemany('INSERT INTO incremental_proof_nodes VALUES(?,?,?,?,?) '
                'ON CONFLICT(namespace,prefix) DO UPDATE SET body=excluded.body,digest=excluded.digest,size=excluded.size',rows)
            self.metrics['nodes_written']+=len(rows)
            self._dirty={};self._cache={}
        for key,value in rows:
            if type(key) is not str or not _valid_digest(value):raise ProofError('invalid bulk seed row')
            current=self._address(key)[:MIN_DEPTH]
            if prefix is not None and current<prefix:raise ProofError('bulk seed route order changed')
            if current!=prefix:
                flush();prefix=current;bucket={}
            if key in bucket:raise ProofError('duplicate bulk seed key')
            bucket[key]=value
        flush()
        if not children:return
        for depth in range(MIN_DEPTH-1,-1,-1):
            parents={}
            for child,value in children.items():parents.setdefault(child[:-1],{})[child[-1]]=value
            children={prefix:self._store(prefix,'b',items) for prefix,items in parents.items()}
        stored=[(self.namespace,p,_storage_body(value[0],self.storage),*value[1:]) for p,value in sorted(self._dirty.items()) if value is not None]
        self.connection.executemany('INSERT INTO incremental_proof_nodes VALUES(?,?,?,?,?) '
            'ON CONFLICT(namespace,prefix) DO UPDATE SET body=excluded.body,digest=excluded.digest,size=excluded.size',stored)
        self.metrics['nodes_written']+=len(stored)
        self.root,self.size=children['']
        self._dirty={};self._cache={}

    def repack_storage(self):
        """Lossless private-node migration under the caller's transaction.

        Every existing node encoding/digest is validated. Roots, keys, values,
        namespaces and node digests stay byte-for-byte canonical. This does
        not reclaim SQLite pages or authorize deletion of an old database.
        """
        self.release_cache()
        result=dict(rows_read=0,rows_changed=0,before_body_bytes=0,after_body_bytes=0)
        cursor=self.connection.execute('SELECT prefix,body,digest,size FROM incremental_proof_nodes WHERE namespace=? ORDER BY prefix',(self.namespace,))
        while batch:=cursor.fetchmany(128):
            writes=[]
            for prefix,stored,digest,size in batch:
                self._load(prefix,digest,size)
                body=canonical_node_body(stored);packed=_storage_body(body,self.storage)
                result['rows_read']+=1;result['before_body_bytes']+=len(stored);result['after_body_bytes']+=len(packed)
                if stored!=packed:writes.append((packed,self.namespace,prefix))
            self.connection.executemany('UPDATE incremental_proof_nodes SET body=? WHERE namespace=? AND prefix=?',writes)
            result['rows_changed']+=len(writes);self.release_cache()
        return result

    @staticmethod
    def retire(connection,namespace):
        connection.execute('DELETE FROM incremental_proof_nodes WHERE namespace=?',(namespace,))


class DeferredProofMap:
    """Coalesce one owner's transaction before rebuilding authenticated paths.

    Point reads see staged leaf values. Reading root/size flushes through the
    exact canonical ProofMap algorithm; it neither commits SQLite nor changes
    the stored ABI. Discard the object after transaction rollback, as with any
    mutated ProofMap. This is opt-in for contribution owners, never a delayed
    publication or a separate cache authority.
    """
    def __init__(self,proof):self.proof=proof;self.pending={}

    def update(self,changes):
        if any(type(k) is not str or v is not None and not _valid_digest(v) for k,v in changes.items()):
            raise ProofError('invalid proof map value')
        self.pending.update(changes)

    def get_many(self,keys):
        keys=list(dict.fromkeys(keys))
        if any(type(key) is not str for key in keys):raise ProofError('invalid proof map key')
        result=self.proof.get_many([key for key in keys if key not in self.pending])
        result.update({key:self.pending[key] for key in keys if key in self.pending})
        return result

    def flush(self):
        if self.pending:
            self.proof.update(self.pending);self.pending.clear()

    @property
    def root(self):self.flush();return self.proof.root

    @property
    def size(self):self.flush();return self.proof.size
