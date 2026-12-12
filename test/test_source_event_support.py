import ctypes
import fcntl
import os
from pathlib import Path
import struct

import pytest

from stockagent.live.source_event_index import SourceRule
from stockagent.live.source_event_matching import compile_selector
from stockagent.live.source_event_pump import EventPump


def test_live_frame_rejects_a_database_older_than_the_acknowledged_barrier(tmp_path,monkeypatch):
    import stockagent.live.source_event_index as module
    from stockagent import private_json
    class Channel:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def settimeout(self,*args):pass
        def connect(self,*args):pass
        def sendall(self,*args):pass
        def recv(self,*args):return private_json.dumps(dict(database='unused',epoch='e',sequence=5))+b'\n'
    closed=[]
    class StaleFrame(module.SourceFrame):
        def __init__(self,*args,**kwargs):self.head=dict(repository=str(tmp_path),sequence=4)
        def close(self):closed.append(True)
    monkeypatch.setattr(module.socket,'socket',lambda *args:Channel())
    with pytest.raises(module.SourceProofUnavailable,match='barrier sequence'):
        StaleFrame.live(tmp_path,tmp_path/'unused.sock')
    assert closed==[True]


def test_snapshot_reports_actor_reply_timeout_without_faking_a_frame(tmp_path, monkeypatch):
    import stockagent.live.source_event_index as module

    class DelayedActor:
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def settimeout(self, value):assert 0 < value <= 2
        def connect(self,*args):pass
        def sendall(self,*args):pass
        def recv(self,*args):raise TimeoutError("observer did not reply")

    monkeypatch.setattr(module.socket, 'socket', lambda *args: DelayedActor())
    with pytest.raises(module.SourceSnapshotTimeout, match='observer_reply') as error:
        module.SourceFrame.live(tmp_path, tmp_path/'observer.sock', deadline_seconds=2)
    assert error.value.phase == 'observer_reply'


@pytest.mark.parametrize('pattern', ['a/*_features.parquet','a/**/archive.parquet','a/trade_date=*/data.parquet',
                                    'a/*/*/facts.parquet','a/[AB]?*.parquet'])
@pytest.mark.parametrize('kind',['pattern','raw'])
def test_compiled_selector_matches_component_oracle(pattern,kind):
    rule=SourceRule('g','/tmp/'+pattern,kind)
    match=compile_selector(rule.pattern,kind)
    for suffix in ['a/a_features.parquet','a/.hidden_features.parquet','a/x/a_features.parquet',
                   'a/archive.parquet','a/x/archive.parquet','a/.x/x/archive.parquet.manifest.json',
                   'a/trade_date=2026-01-01/data.parquet','a/A1.parquet','a/x/y/facts.parquet',
                   'a/A_features.parquet.manifest.json','a/AX.parquet.bak.parquet']:
        path=Path('/tmp/'+suffix)
        if kind=='raw':expected=SourceRule._match_parts(path.parts,Path(rule.pattern).parts)
        else:
            expected=path.name.endswith(('.parquet','.parquet.manifest.json')) and SourceRule._match_parts(path.parts,Path(rule.pattern+'*').parts)
        assert match(str(path))==expected


def test_pump_preserves_events_during_slow_actor_and_fences_kernel_queue(tmp_path):
    libc=ctypes.CDLL(None,use_errno=True);fd=libc.inotify_init1(os.O_NONBLOCK|os.O_CLOEXEC)
    assert fd>=0
    assert libc.inotify_add_watch(fd,os.fsencode(tmp_path),0x100)>=0
    try:
        with_pump=EventPump(fd)
        try:
            for i in range(18000):(tmp_path/str(i)).touch()
            names=set()
            for raw in with_pump.barrier():
                offset=0
                while offset<len(raw):
                    wd,mask,cookie,n=struct.unpack_from('iIII',raw,offset);offset+=16
                    assert not mask&0x4000
                    names.add(raw[offset:offset+n].split(b'\0',1)[0]);offset+=n
            assert len(names)==18000
            assert with_pump.barrier()==[]
        finally:with_pump.close()
    finally:os.close(fd)


def test_pump_leaves_post_cutoff_events_for_the_next_barrier(monkeypatch):
    read_end, write_end = os.pipe2(os.O_NONBLOCK | os.O_CLOEXEC)
    original = fcntl.ioctl
    captured = []

    def deliver_after_cutoff(fd, command, buffer, mutate):
        result = original(fd, command, buffer, mutate)
        if fd == read_end and not captured:
            captured.append(buffer[0])
            os.write(write_end, b"after-cutoff")
        return result

    monkeypatch.setattr(fcntl, "ioctl", deliver_after_cutoff)
    pump = EventPump(read_end)
    try:
        assert pump.barrier() == []
        assert captured == [0]
        assert b"".join(pump.barrier()) == b"after-cutoff"
        assert pump.barrier() == []
    finally:
        pump.close()
        os.close(read_end)
        os.close(write_end)
