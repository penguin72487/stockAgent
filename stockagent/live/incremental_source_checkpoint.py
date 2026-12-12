"""Mirror one accepted source Merkle tree, diffing only changed branches.

The caller commits the new checkpoint and its pending work together. A source
epoch change or pruning of an unrelated global journal cannot erase this
consumer's previous proof. Only the latest tree is retained; obsolete private
subtrees are removed as part of their replacement, without a full GC walk.
"""
from stockagent.live.incremental_proof_map import ProofMap,ProofError


class SourceCheckpoint:
    def __init__(self,connection,namespace):
        self.c=connection;self.namespace=namespace
        self.metrics=dict(nodes_read=0,nodes_copied=0)

    def update(self,current,previous=None):
        if current.namespace!=self.namespace or current.route!='sha256':
            raise ProofError('source checkpoint namespace or routing differs')
        if previous is None and self.c.execute('SELECT 1 FROM incremental_proof_nodes WHERE namespace=? LIMIT 1',(self.namespace,)).fetchone():
            raise ProofError('uncheckpointed source mirror nodes')
        old=ProofMap(self.c,self.namespace,root=previous[0] if previous else None,size=previous[1] if previous else 0)
        if old.size:old._load('',old.root,old.size)
        changed=set()
        def values(proof,prefix,digest,size):
            if not size:return {}
            kind,items=proof._load(prefix,digest,size)
            if kind=='l':return dict(items)
            result={}
            for edge,(child,n) in items.items():result.update(values(proof,prefix+edge,child,n))
            return result
        def remove(prefix):
            self.c.execute('DELETE FROM incremental_proof_nodes WHERE namespace=? AND prefix>=? AND prefix<?',
                           (self.namespace,prefix,prefix+'\uffff'))
        def copy_node(prefix,digest,size):
            current._load(prefix,digest,size)
            row=current.connection.execute('SELECT body,digest,size FROM incremental_proof_nodes WHERE namespace=? AND prefix=?',
                                           (self.namespace,prefix)).fetchone()
            if row is None or row[1:]!=(digest,size):raise ProofError('source mirror input changed')
            self.c.execute('INSERT INTO incremental_proof_nodes VALUES(?,?,?,?,?) ON CONFLICT(namespace,prefix) '
                           'DO UPDATE SET body=excluded.body,digest=excluded.digest,size=excluded.size',
                           (self.namespace,prefix,*row));self.metrics['nodes_copied']+=1
        def copy_tree(prefix,digest,size):
            if not size:return
            kind,items=current._load(prefix,digest,size)
            if kind=='b':
                for edge,(child,n) in items.items():copy_tree(prefix+edge,child,n)
            copy_node(prefix,digest,size)
        def visit(prefix,a,an,b,bn):
            if an==bn and a==b:return
            ak,av=old._load(prefix,a,an);bk,bv=current._load(prefix,b,bn);self.metrics['nodes_read']+=2
            if ak==bk=='b':
                for edge in av.keys()|bv.keys():visit(prefix+edge,*av.get(edge,(None,0)),*bv.get(edge,(None,0)))
                copy_node(prefix,b,bn)
            else:
                before=values(old,prefix,a,an);after=values(current,prefix,b,bn)
                changed.update(key for key in before.keys()|after.keys() if before.get(key)!=after.get(key))
                remove(prefix);copy_tree(prefix,b,bn)
        visit('',old.root,old.size,current.root,current.size)
        return changed
