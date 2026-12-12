"""Kernel-filtered maps must retain the complete shared-inode safety proof."""
import errno
import mmap
import os
from pathlib import Path

import pytest

from stockagent.live import source_process_mappings as maps


def text_oracle(path):
    result=set()
    for line in Path(path).read_text().splitlines():
        fields=line.split(None,5)
        if len(fields)<5 or 's' not in fields[1] or fields[4]=='0':continue
        major,minor=fields[3].split(':')
        result.add((os.makedev(int(major,16),int(minor,16)),int(fields[4]),'w' in fields[1]))
    return result


def test_kernel_query_matches_text_with_shared_readonly_writable_and_private_maps(tmp_path):
    paths=[tmp_path/str(n) for n in range(3)]
    for path in paths:path.write_bytes(b'\0'*mmap.PAGESIZE)
    descriptors=[os.open(path,os.O_RDWR) for path in paths]
    regions=[mmap.mmap(descriptors[0],mmap.PAGESIZE,flags=mmap.MAP_SHARED,prot=mmap.PROT_READ),
             mmap.mmap(descriptors[1],mmap.PAGESIZE,flags=mmap.MAP_SHARED,prot=mmap.PROT_READ|mmap.PROT_WRITE),
             mmap.mmap(descriptors[2],mmap.PAGESIZE,flags=mmap.MAP_PRIVATE,prot=mmap.PROT_READ|mmap.PROT_WRITE)]
    for descriptor in descriptors:os.close(descriptor)
    try:
        path='/proc/self/maps';metrics={}
        actual=set(maps.shared_file_mappings(path,metrics=metrics))
        assert actual==text_oracle(path)
        assert (paths[0].stat().st_dev,paths[0].stat().st_ino,False) in actual
        assert (paths[1].stat().st_dev,paths[1].stat().st_ino,True) in actual
        assert not any(pair[1]==paths[2].stat().st_ino for pair in actual)
        assert metrics.get('process_map_queries',0)>0 or metrics.get('process_map_fallbacks',0)>0
    finally:
        for region in regions:region.close()


def test_unsupported_query_uses_complete_text_instead_of_an_empty_proof(tmp_path,monkeypatch):
    path=tmp_path/'maps'
    path.write_text('1000-2000 rw-p 0 08:01 10 private\n'
                    '2000-3000 r--s 0 08:01 11 read-only\n'
                    '3000-4000 rw-s 0 08:02 12 writer\n')
    def unsupported(*args):raise OSError(errno.ENOTTY,'not supported')
    monkeypatch.setattr(maps.fcntl,'ioctl',unsupported)
    metrics={}
    assert set(maps.shared_file_mappings(path,metrics=metrics))==text_oracle(path)
    assert metrics['process_map_fallbacks']==1 and metrics['process_map_text_rows']==3


def test_permission_and_unexpected_query_errors_are_not_no_writers(tmp_path,monkeypatch):
    path=tmp_path/'maps';path.write_text('')
    for code in (errno.EACCES,errno.EPERM,errno.EIO):
        def denied(*args):raise OSError(code,'denied')
        monkeypatch.setattr(maps.fcntl,'ioctl',denied)
        with pytest.raises(OSError) as error:list(maps.shared_file_mappings(path))
        assert error.value.errno==code


def test_kernel_response_must_advance_the_address_and_be_shared(tmp_path,monkeypatch):
    path=tmp_path/'maps';path.write_text('')
    def broken(fd,op,buffer,mutate):
        fields=list(maps.QUERY.unpack(buffer));fields[3:6]=[0,0,0]
        maps.QUERY.pack_into(buffer,0,*fields)
    monkeypatch.setattr(maps.fcntl,'ioctl',broken)
    with pytest.raises(ValueError,match='mapping response'):list(maps.shared_file_mappings(path))


def test_file_backed_sysv_inode_zero_is_skipped_and_iteration_continues(tmp_path,monkeypatch):
    path=tmp_path/'maps';path.write_text('')
    def response(fd,op,buffer,mutate):
        fields=list(maps.QUERY.unpack(buffer))
        if fields[2]==8192:raise OSError(errno.ENOENT,'end')
        fields[3:6]=[0,8192,maps.SHARED];fields[8]=0
        maps.QUERY.pack_into(buffer,0,*fields)
    monkeypatch.setattr(maps.fcntl,'ioctl',response)
    assert list(maps.shared_file_mappings(path))==[]
