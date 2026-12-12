"""ABBA of the packed publisher's SQLite routing, with no source data writes.

The two temporary indexes use the canonical E scratch and free-space guard.
Both variants perform identical member updates and compare their full output.
This is metadata routing evidence, not a complete raw backup speed claim.
"""
from __future__ import annotations

import argparse
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import resource
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from stockagent.data_sync.packed_metadata import MetadataRows
from stockagent.data_sync.desync_snapshots import atomic_write_json


def trial(count,optimized,*,cold_pages=False):
    start=time.perf_counter()
    with MetadataRows(dict,dict,memory_rows=128) as entries, MetadataRows(dict,dict,memory_rows=128) as old:
        def records(prior):
            for number in range(count):
                yield {'path':f'data_finmind/raw/table/{number:09d}.json.gz','kind':'file','size':number%1000,
                    'mode':0o600,'metadata':'x'*512,**({'sha256':'a'*64,
                    'storage':{'kind':'blob','object_sha256':'b'*64}} if prior else {})}
        entries.extend(records(False));old.extend(records(True))
        if cold_pages:
            # Only these owned disposable fixture files; never flush/drop
            # system caches or touch another service's metadata database.
            for index in (entries,old):
                index._db.commit()
                fd=os.open(Path(index._scratch.name,'index.sqlite'),os.O_RDWR)
                try:
                    os.fsync(fd)
                    os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED)
                finally:os.close(fd)
        built=time.perf_counter()
        with old.ordered_file_hints() if optimized else nullcontext(old.take_file_hint) as lookup:
            for row in entries.in_publication_order() if optimized else entries:
                prior=lookup(row['path'])
                row.update(sha256=prior['sha256'],storage=prior['storage'])
                entries.update(row,changed_bucket=0)
        routed=time.perf_counter()
        digest=hashlib.sha256();rows=0
        for row in entries:
            digest.update(json.dumps(row,sort_keys=True,separators=(',',':')).encode());rows+=1
        indexes=sum(Path(index._scratch.name,'index.sqlite').stat().st_size for index in (entries,old))
    return {'optimized':optimized,'rows':rows,'output_sha256':digest.hexdigest(),
            'build_seconds':built-start,'routing_seconds':routed-built,'complete_metadata_seconds':time.perf_counter()-start,
            'index_bytes':indexes}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rows',type=int,default=100000)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--cold-pages',action='store_true')
    args=parser.parse_args()
    if not 1000<=args.rows<=500000 or args.output.exists():parser.error('use a bounded fresh trial')
    trials=[]
    for variant in (False,True,True,False):
        row=trial(args.rows,variant,cold_pages=args.cold_pages);trials.append(row)
        print(json.dumps(row),flush=True)
    if len({(row['rows'],row['output_sha256']) for row in trials})!=1:raise RuntimeError('routing output differs')
    result={'contract':'stockagent.packed_routing_abba.v1','scope':'metadata_only',
            'trials':trials,'outputs_identical':True,'cold_fixture_pages':args.cold_pages,'source_payloads_read':False,
            'cold_objects_modified':False,'peak_rss_kib':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}
    atomic_write_json(args.output,result,durable=True)


if __name__=='__main__':main()
