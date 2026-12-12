import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

from stockagent.live.source_event_index import SourceFrame


def test_daemon_disconnect_duplicate_owner_and_explicit_restart(tmp_path):
    script=Path(__file__).resolve().parents[1]/'scripts/observe_monitor_sources.py'
    database=tmp_path/'index.sqlite3';endpoint=tmp_path/'source.sock'
    args=[sys.executable,str(script),'--root',str(tmp_path),'--database',str(database),'--socket',str(endpoint)]
    process=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    def ready(process):
        deadline=time.monotonic()+30
        while True:
            if process.poll() is not None:raise AssertionError(process.communicate())
            try:
                with SourceFrame.live(tmp_path,endpoint):return
            except (OSError,ValueError):pass
            if time.monotonic()>deadline:raise AssertionError('fixture daemon did not become ready')
            time.sleep(.05)
    try:
        ready(process)
        with SourceFrame.live(tmp_path,endpoint) as first:epoch=first.head['epoch']
        duplicate=subprocess.run(args,capture_output=True,text=True,timeout=30.)
        assert duplicate.returncode!=0 and 'active owner' in duplicate.stderr
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:client.connect(str(endpoint))
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
            client.connect(str(endpoint));client.sendall(json.dumps({'op':'barrier','root':str(tmp_path)}).encode()+b'\n')
        with SourceFrame.live(tmp_path,endpoint) as after:assert after.head['epoch']==epoch
        receipt=tmp_path/'data_finmind/sponsor/receipts/a.json';receipt.parent.mkdir(parents=True);receipt.write_text('{}')
        value=SourceFrame.request(tmp_path,endpoint,dict(op='subscribe',owner='aux:finmind:sponsor:receipts',changes={str(receipt):True},base=None))
        assert value['scope']['members'][1]==1
        from stockagent.live.source_event_consumers import acknowledge
        with SourceFrame.live(tmp_path,endpoint) as current:
            assert list(current.scope('aux:finmind:sponsor:receipts'))==[receipt]
            result=acknowledge(current,('record','features','dates'))
            assert result['state']=='acknowledged' and result['cutoff_seq']==current.head['sequence']
    finally:
        process.terminate();process.communicate(timeout=30.)
    refused=subprocess.run(args,capture_output=True,text=True,timeout=30.)
    assert refused.returncode!=0 and 'explicit reconciliation' in refused.stderr
    process=subprocess.Popen([*args,'--reconcile'],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        ready(process)
        with SourceFrame.live(tmp_path,endpoint) as recovered:assert recovered.head['epoch']!=epoch
    finally:process.terminate();process.communicate(timeout=30.)
