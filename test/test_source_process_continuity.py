import ctypes
import mmap
import os

from stockagent.live.source_event_index import SourceObserver,SourceRule
from stockagent.live.source_event_index import SourceFrame


def test_unchanged_process_qualification_is_reused_until_a_watched_inode_is_opened(tmp_path):
    file=tmp_path/'a.parquet';file.write_bytes(b'abcd')
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('o',str(file),'exact')]) as observer:
        first=observer.barrier();assert first['valid'] and observer.metrics['processes_checked']>0
        for _ in range(3):
            observer.barrier();assert observer.metrics['processes_checked']==0
        assert file.read_bytes()==b'abcd'
        second=observer.barrier();assert second['valid'] and observer.metrics['processes_checked']>0
        assert second['sequence']==first['sequence'] and observer.metrics['identities_read']==0
        observer.barrier();assert observer.metrics['processes_checked']==0


def test_preexisting_writable_fd_and_hardlink_open_still_require_process_qualification(tmp_path):
    file=tmp_path/'a.parquet';file.write_bytes(b'abcd');alias=tmp_path/'outside';os.link(file,alias)
    with file.open('r+b') as writer,SourceObserver(tmp_path/'events.sqlite3',[SourceRule('o',str(file),'exact')]) as observer:
        observer.barrier();assert observer.active_writers
        observer.barrier();assert observer.metrics['processes_checked']>0
    with SourceObserver(tmp_path/'events2.sqlite3',[SourceRule('o',str(file),'exact')]) as observer:
        observer.barrier();observer.barrier();assert observer.metrics['processes_checked']==0
        with alias.open('r+b') as writer:
            observer.barrier();assert observer.active_writers and observer.metrics['processes_checked']>0
        observer.barrier();assert not observer.active_writers


def test_readonly_shared_mapping_can_become_writable_without_a_new_open(tmp_path):
    file=tmp_path/'a.parquet';file.write_bytes(b'abcd')
    libc=ctypes.CDLL(None,use_errno=True);libc.mmap.restype=ctypes.c_void_p
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('o',str(file),'exact')]) as observer:
        observer.barrier()
        fd=os.open(file,os.O_RDWR)
        address=libc.mmap(None,4,mmap.PROT_READ,mmap.MAP_SHARED,fd,0);os.close(fd)
        assert address not in (None,ctypes.c_void_p(-1).value)
        try:
            head=observer.barrier();assert head['valid'] and str(file) in observer.potential_mappings
            observer.barrier();assert observer.metrics['processes_checked']>0
            assert libc.mprotect(ctypes.c_void_p(address),ctypes.c_size_t(4),mmap.PROT_READ|mmap.PROT_WRITE)==0
            head=observer.barrier();assert not head['valid'] and str(file) in observer.mapped_writers
        finally:assert libc.munmap(ctypes.c_void_p(address),ctypes.c_size_t(4))==0


def test_closed_frame_releases_complete_parity_materialization(tmp_path):
    file=tmp_path/'a.parquet';file.write_bytes(b'abcd')
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('o',str(file),'exact')]) as observer:
        observer.barrier();frame=SourceFrame(observer.database)
        assert list(frame.selected['o'])==[file] and frame.memo and frame.proofs
        head=dict(frame.head);frame.close()
        assert frame._selected is None and not frame.memo and not frame.proofs and frame.head==head
