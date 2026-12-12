#!/usr/bin/env python3
"""Canonical read-only local source index. No acquisition or resource ceilings."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import select
import signal
import socket
import sqlite3
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))

from stockagent.live.source_event_index import SourceObserver,SourceFrame,SourceProofUnavailable,inventory_rules,file_identity
from downloader.finmind_monitor_contributions import FinMindQueueCoordination


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,default=ROOT)
    parser.add_argument('--database',type=Path)
    parser.add_argument('--socket',type=Path)
    parser.add_argument('--reconcile',action='store_true',help='explicit enrollment after lost queue; preserve old receipts')
    parser.add_argument('--bootstrap-after-host-boot',action='store_true',help='enroll file metadata once after a changed kernel boot ID; same-boot queue loss still refuses')
    args=parser.parse_args();root=args.root.absolute()
    database=args.database or root/'artifacts/live/data_monitor/source_events.sqlite3'
    socket_path=args.socket or root/'artifacts/live/data_monitor/source_events.sock'
    if database.exists():
        from stockagent.live.source_event_bootstrap import active_owner
        if active_owner(database):raise SourceProofUnavailable('source observer database has an active owner')
    if socket_path.exists():
        import stat
        info=socket_path.lstat()
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid!=os.geteuid():raise SourceProofUnavailable('untrusted source socket')
        socket_path.unlink()
    def stop(signum,frame):raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    reconcile=args.reconcile
    if database.exists() and not reconcile and args.bootstrap_after_host_boot:
        from stockagent.live.source_event_bootstrap import (
            host_boot_requires_enrollment, planned_same_boot_enrollment, same_boot_recovery_allowed,
        )
        from stockagent.live.source_event_index import IMPLEMENTATION
        reconcile = same_boot_recovery_allowed(database, root, IMPLEMENTATION)
        if reconcile:
            print(json.dumps({'state':'reenrolling_attested_epoch'}),flush=True)
        else:
            reconcile = (host_boot_requires_enrollment(database) or
                         planned_same_boot_enrollment(database, IMPLEMENTATION))
    with SourceObserver(database,inventory_rules(root),reconcile=reconcile,repository=str(root)) as observer:
        while not observer.barrier()['valid']:
            print(json.dumps({'state':'waiting_for_changed_sources','pending':len(observer.unsettled),
                              'mapped':len(observer.mapped_writers)}),flush=True)
            time.sleep(.1)
        # Independent canonical discovery is a one-time enrollment check.
        from stockagent.live.data_monitor_inventory import _selected_files
        while True:
            with SourceFrame(database,epoch=observer.epoch) as frame:
                matches=frame.selected==_selected_files(root)
                previous=frame.head['owners']
            if matches:
                break
            if observer.barrier()['owners']==previous:
                raise SourceProofUnavailable('initial selector parity failed on a stable source root')
        print(json.dumps({'state':'enrolled','epoch':observer.epoch,'database':str(database),'enrollment':observer.enrollment_cost,
                          'owners':len(observer.rules),'metrics':observer.metrics}),flush=True)
        from stockagent.live.source_event_bootstrap import attest
        attest(database,observer.head)
        from stockagent.live.data_monitor_inventory import tw_public_inventory_manifests
        manifests=tw_public_inventory_manifests(root)
        def signature():
            identities=[]
            for manifest in manifests:
                try:identities.append(file_identity(manifest.stat()))
                except FileNotFoundError:identities.append(None)
            return tuple(identities)
        observed_manifest=signature()
        finmind_readers=FinMindQueueCoordination(root)
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as server:
            server.bind(str(socket_path));os.chmod(socket_path,0o600);server.listen()
            notify=os.environ.get('NOTIFY_SOCKET')
            if notify:
                with socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM) as ready:
                    ready.connect('\0'+notify[1:] if notify.startswith('@') else notify)
                    ready.sendall(b'READY=1\nSTATUS=Source event epoch enrolled and selector parity verified')
            try:
                while observer.valid:
                    readable,_,_=select.select([server,observer.fd],[],[],finmind_readers.expire())
                    if observer.fd in readable:
                        observer._drain(collect_only=True)
                    if server not in readable:continue
                    with server.accept()[0] as client:
                        client.settimeout(5.);raw=b''
                        try:
                            while not raw.endswith(b'\n') and len(raw)<4*1024*1024:
                                part=client.recv(65536)
                                if not part:break
                                raw+=part
                        except OSError:
                            # Lost/slow client is not loss of the inotify epoch.
                            continue
                        if not raw:continue
                        pin=False
                        try:
                            request=json.loads(raw)
                            if request.get('root')!=str(root):raise ValueError('unknown source repository')
                            if request.get('op')=='subscribe_stream' and set(request)=={'op','root','owner','target'}:
                                def members():
                                    client.sendall(b'{"stream":"ready"}\n');received=0
                                    while True:
                                        line=b''
                                        while not line.endswith(b'\n') and len(line)<4*1024*1024:
                                            part=client.recv(65536)
                                            if not part:raise ValueError('source enrollment stream disconnected')
                                            line+=part
                                        value=json.loads(line)
                                        if value=={'complete':True}:return
                                        if type(value) is not dict or set(value)!={'members'} or type(value['members']) is not list:
                                            raise ValueError('invalid source stream message')
                                        yield value['members']
                                        received+=len(value['members']);client.sendall(json.dumps({'received':received}).encode()+b'\n')
                                scope=observer.subscribe_stream(request['owner'],request['target'],members())
                                client.sendall(json.dumps({'scope':scope},separators=(',',':')).encode()+b'\n')
                                continue
                            if request.get('op')=='subscribe' and set(request)=={'op','root','owner','changes','base'}:
                                scope=observer.subscribe(request['owner'],request['changes'],base=request['base'])
                                client.sendall(json.dumps({'scope':scope},separators=(',',':')).encode()+b'\n')
                                continue
                            if request.get('op')=='finmind_ack' and set(request)=={'op','root','owner','source'}:
                                from downloader.finmind_monitor_contributions import acknowledge_queue
                                owner=request['owner']
                                if owner not in ('sponsor','complement'):raise ValueError('unknown FinMind ACK owner')
                                result=acknowledge_queue(root/'data_finmind'/owner/'queue.sqlite3',request['source'])
                                client.sendall(json.dumps({'ack':result},separators=(',',':')).encode()+b'\n')
                                continue
                            if request.get('op')=='finmind_queue_coordination' and set(request)=={'op','root','owner'}:
                                # Fixed provider paths only. The actor initializes
                                # SQLite sidecars, never returns source rows.
                                identity=finmind_readers.prime(request['owner'])
                                client.sendall(json.dumps({'identity':identity},separators=(',',':')).encode()+b'\n')
                                continue
                            if request.get('op')=='ack' and set(request)=={'op','root','epoch','sequence','consumers'}:
                                from stockagent.live.source_event_consumers import acknowledge_connection
                                c=observer.connection;c.execute('BEGIN IMMEDIATE')
                                try:
                                    result=acknowledge_connection(c,request['epoch'],request['sequence'],request['consumers'])
                                    c.commit()
                                except BaseException:c.rollback();raise
                                client.sendall(json.dumps({'ack':result},separators=(',',':')).encode()+b'\n')
                                continue
                            progress=None
                            if request=={'op':'snapshot','root':str(root),'progress':True}:
                                def progress(stage,processed):
                                    try:
                                        client.sendall(json.dumps({'progress':dict(stage=stage,processed=processed)},separators=(',',':')).encode()+b'\n')
                                    except OSError:
                                        # Reporting is optional. A deadline
                                        # cannot invalidate a source barrier.
                                        pass
                                request={'op':'snapshot','root':str(root)}
                            if request not in ({'op':'barrier','root':str(root)},{'op':'snapshot','root':str(root)}):raise ValueError('unknown source request')
                            current=signature()
                            if current!=observed_manifest:
                                observer.reconfigure(inventory_rules(root));observed_manifest=current
                            head=observer.barrier(progress=progress)
                            result={'database':str(database),'epoch':head['epoch'],'sequence':head['sequence'],
                                    'metrics':observer.metrics}
                            if request['op']=='snapshot':
                                if head['valid']:pin=True
                                else:result={'pending':head['reason']}
                        except (ValueError,OSError,sqlite3.Error) as error:result={'error':str(error)}
                        try:
                            client.sendall(json.dumps(result,separators=(',',':')).encode()+b'\n')
                            if pin:
                                raw=b''
                                while not raw.endswith(b'\n') and len(raw)<256:
                                    part=client.recv(256)
                                    if not part:break
                                    raw+=part
                                if json.loads(raw)=={'pinned':head['sequence'],'epoch':head['epoch']}:
                                    client.sendall(b'{"pinned":true}\n')
                        except (OSError,ValueError):pass
            finally:
                finmind_readers.close()
                socket_path.unlink(missing_ok=True)
        raise SourceProofUnavailable(observer.head.get('reason') or 'source observer lost its event epoch')


if __name__=='__main__':
    try:raise SystemExit(main())
    except KeyboardInterrupt:raise SystemExit(0)
