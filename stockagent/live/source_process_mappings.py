"""Read all shared file mappings without formatting unrelated private VMAs.

Linux's PROCMAP_QUERY has the same per-VMA observation boundary as /proc/maps.
Every invocation still queries every process. No PID, VMA or permission result
is cached; inotify and the caller's final barrier fence concurrent opens.
"""
import errno
import fcntl
import os
import struct

# Linux UAPI struct procmap_query and asm-generic _IOWR('f', 17, ...).
# The ABI uses fixed-width fields, including on a 32-bit userspace.
QUERY=struct.Struct('=9Q4I2Q')
PROCMAP_QUERY=(3<<30)|(QUERY.size<<16)|(ord('f')<<8)|17
SHARED=0x08
FLAGS=SHARED|0x10|0x20  # shared, covering-or-next, file-backed


def shared_file_mappings(path,*,metrics=None):
    """Yield (dev, inode, writable), retaining readonly mprotect candidates.

    Unsupported kernels use the complete text reader. Permission, malformed
    response and unexpected I/O errors propagate; none proves no writers.
    """
    counts=metrics if metrics is not None else {}
    def count(name):counts[name]=counts.get(name,0)+1
    with open(path,'rb') as stream:
        address=0
        while True:
            buffer=bytearray(QUERY.pack(QUERY.size,FLAGS,address,*([0]*12)))
            try:
                count('process_map_queries')
                fcntl.ioctl(stream.fileno(),PROCMAP_QUERY,buffer,True)
            except OSError as error:
                if error.errno==errno.ENOENT:return
                if address==0 and error.errno in (errno.ENOTTY,errno.EOPNOTSUPP,errno.EINVAL):
                    count('process_map_fallbacks')
                    break
                raise
            fields=QUERY.unpack(buffer)
            start,end,flags=fields[3:6];inode=fields[8]
            if not (start<end and end>address and flags&SHARED):
                raise ValueError('invalid shared mapping response')
            count('process_map_ioctl_rows')
            address=end
            # SysV shared memory can have vm_file but inode 0. The text
            # qualification excludes it too: no enrolled file can match it.
            if inode:yield os.makedev(fields[9],fields[10]),inode,bool(flags&0x02)
        # ioctl does not move the text offset. The initial rejection has
        # yielded no VMA, so the original full proof is still obtained once.
        for line in stream:
            count('process_map_text_rows')
            fields=line.split(None,5)
            if len(fields)<5 or b's' not in fields[1] or fields[4]==b'0':continue
            major,minor=fields[3].split(b':')
            yield os.makedev(int(major,16),int(minor,16)),int(fields[4]),b'w' in fields[1]
