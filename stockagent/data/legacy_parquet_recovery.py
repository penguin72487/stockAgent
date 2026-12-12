"""Read a complete legacy Parquet object followed by one or two extra bytes.

Never truncate or replace the original. The bounded prefix view exposes only
the uniquely framed complete object; every page is decoded by the normal
migration writer and the original byte signature remains fenced throughout.
"""
from __future__ import annotations

from contextlib import contextmanager
import io
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


class LegacyParquetFramingError(ValueError):
    """The observed bytes cannot be read as an original or framed Parquet."""


def _signature(path):
    value=path.stat()
    return value.st_dev,value.st_ino,value.st_size,value.st_mtime_ns,value.st_ctime_ns


class _PrefixView(io.RawIOBase):
    def __init__(self,path,size):
        super().__init__()
        self.source=path.open('rb');self.size=size

    def readable(self):return True
    def seekable(self):return True
    def tell(self):return self.source.tell()

    def seek(self,offset,whence=0):
        target=offset if whence==0 else self.tell()+offset if whence==1 else self.size+offset if whence==2 else -1
        if not 0<=target<=self.size:
            raise OSError('legacy prefix read escaped complete Parquet object')
        return self.source.seek(target)

    def read(self,size=-1):
        remaining=self.size-self.tell()
        return self.source.read(remaining if size is None or size<0 else min(size,remaining))

    def readinto(self,buffer):
        data=self.read(len(buffer));buffer[:len(data)]=data
        return len(data)

    def close(self):
        if not self.closed:self.source.close()
        super().close()


class _RecoveredSnapshot:
    def __init__(self,path):
        self.path=Path(path)
        if self.path.is_symlink():raise ValueError('legacy recovery cannot follow a source leaf link')
        self.before=_signature(self.path)
        size=self.before[2]
        if size<13:raise LegacyParquetFramingError('legacy source has no recoverable complete footer')
        with self.path.open('rb') as source:
            if source.read(4)!=b'PAR1':raise LegacyParquetFramingError('legacy source header is not Parquet')
            source.seek(max(0,size-10));tail=source.read(10)
        candidates=[]
        for trailer_bytes in (1,2):
            end=len(tail)-trailer_bytes
            footer_size=int.from_bytes(tail[end-8:end-4],'little')
            if tail[end-4:end]==b'PAR1' and 0<footer_size<=size-trailer_bytes-12:
                candidates.append(trailer_bytes)
        if len(candidates)!=1:
            raise LegacyParquetFramingError('legacy source has no unique complete footer with at most two trailing bytes')
        trailer_bytes=candidates[0]
        self.view=_PrefixView(self.path,size-trailer_bytes)
        self.arrow=pa.PythonFile(self.view,mode='r')
        try:
            self.parquet=pq.ParquetFile(self.arrow)
            self.schema=self.parquet.schema_arrow
            self.rows=self.parquet.metadata.num_rows
            self.member_footers=(self.parquet.metadata,)
            self.members=[self.path]
            self.recovery={'contract':('one_byte_after_complete_parquet_v1' if trailer_bytes==1
                                      else 'two_bytes_after_complete_parquet_v1'),
                'original_bytes':size,'complete_prefix_bytes':size-trailer_bytes,
                'trailing_bytes':trailer_bytes,
                'retained_trailing_byte_hex':tail[-trailer_bytes:].hex(),'original_modified':False}
            self.verify()
        except BaseException:
            self.close();raise

    def verify(self):
        if _signature(self.path)!=self.before:
            raise OSError('legacy source changed during framed recovery')

    def iter_batches(self,**kwargs):
        self.verify()
        yield from self.parquet.iter_batches(**kwargs)
        self.verify()

    def close(self):
        self.arrow.close()
        self.view.close()


@contextmanager
def legacy_snapshot(path):
    from stockagent.data.partitioned_parquet import ParquetSource
    recovered=None
    try:
        try:source=ParquetSource(path)
        except pa.ArrowInvalid:
            recovered=source=_RecoveredSnapshot(path)
        yield source
    finally:
        if recovered is not None:recovered.close()
