"""Reuse the recipe, never the acceptance, of an independently decoded paper candidate."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

from stockagent.data_sync import offline_replay_policy as policy, paper_candidate_stream as parts
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import read_stable_bytes

IMPLEMENTATION=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def seed(queue, stage, private, dataset, status, index, *, workspace, config,guard, minimum=4<<20):
    release=json.loads(read_stable_bytes(queue/'paper-parts-release.json',maximum=65536))
    if (release.get('verified_range_reuse_sha256')!=IMPLEMENTATION or dataset not in policy.APPROVED_PAPER_REPAIR_CANDIDATES
            or release.get('indexes',{}).get(dataset)!=status.get('index_sha256')):
        return {'enabled':False}
    plans={}; parents=[]; ignored=[]
    with closing(parts._indexed(index)) as current:
        for peer in sorted(policy.APPROVED_PAPER_REPAIR_CANDIDATES):
            receipt=queue/peer/'status.json'
            if peer==dataset or not receipt.is_file():continue
            previous=json.loads(read_stable_bytes(receipt,maximum=2<<20))
            proof=previous.get('D_full_source_readback') or {}
            if (not policy.paper_candidate_full_readback_matches(previous) or proof.get('physical_D_only') is not True
                    or previous.get('dataset')!=peer or proof.get('source_index_sha256')!=release['indexes'].get(peer)):
                continue
            guard()
            try:
                reader=previous['reader_handoff']
                if (reader.get('dataset')!=peer or reader.get('manifest_sha256')!=proof['manifest_sha256']
                        or reader.get('snapshot_id')!=proof['snapshot_id']):
                    raise SnapshotError('peer generation differs from its own original readback')
                fence=parts.dependencies(private,reader)
                if parts.fence_sha(fence)!=proof.get('source_fence_sha256'):raise SnapshotError('parent recovery fence changed')
                catalog=parts.load_catalog(private,reader)
                fixed=parts.physical_generation(private,*parts.triple(reader))
                raw=parts.inflate(parts.read_blob(private,fixed,'source-index.deflate',parts.INDEX_LIMIT),
                                  catalog['index_bytes'],parts.INDEX_LIMIT)
                if parts.sha(raw)!=proof['source_index_sha256']:raise SnapshotError('parent source index differs')
                local={}
                with closing(sqlite3.connect(':memory:')) as parent:
                    parts.open_index_image(parent,raw);del raw
                    for name,spans in catalog['exceptions'].items():
                        if name in plans:continue
                        qry="SELECT bytes,sha FROM files WHERE path=? AND kind='file' AND state='verified'"
                        match=current.execute(qry,(name,)).fetchone()
                        if match is None or match[0]<minimum or parent.execute(qry,(name,)).fetchone()!=match:continue
                        if sum(n for n,_ in parts._merged(spans))!=match[0]:raise SnapshotError('parent extent total differs')
                        local[name]=(match[0],spans)
                parts.check_fence(fence)
                plans.update(local)
                if local:parents.append(reader['manifest_sha256'])
            except (OSError,SnapshotError,sqlite3.Error) as exc:
                # An optional parent is not a source. Discard all of its suggestions;
                # the ordinary range encoder still owns the actual C bytes.
                ignored.append([peer,type(exc).__name__])
    result={'enabled':True,'added_files':0,'added_bytes':0,'accepted_for_this_candidate':False,
            'peer_manifests':parents,'unusable_optional_peers':ignored}
    if not plans:return result
    parts.directory(stage)
    estimate=(1<<20)+sum(sum(len(json.dumps(d))+len(name)+256 for _,d in spans) for name,(_,spans) in plans.items())*3
    with parts.budget(workspace,config,parts.sha(('recipe:'+str(stage)).encode()),estimate), \
            closing(parts._checkpoint(stage,dataset,status)) as journal:
        for name,(size,spans) in plans.items():
            guard()
            rows=journal.execute('SELECT offset,size,body FROM segments WHERE name=? ORDER BY offset',(name,)).fetchall()
            start=0
            for i,(at,n,desc) in enumerate(rows):
                if i>=len(spans) or at!=start or [n,json.loads(desc)]!=spans[i]:break
                start+=n
            else:
                if start==size:continue
                with journal:
                    at=start
                    for n,desc in spans[len(rows):]:
                        journal.execute('INSERT INTO segments VALUES(?,?,?,?)',(name,at,n,json.dumps(desc,separators=(',',':'))))
                        at+=n
                    if at!=size:raise SnapshotError('reused recipe does not cover its verified source')
                result['added_files']+=1;result['added_bytes']+=size-start
    return result
