"""Bounded push interface for the shared ordered Parquet stream publisher.

Converters that naturally emit tables use this sink without first building a
whole-history temporary Parquet. One consumer owns the original stream writer;
backpressure and failure propagation keep at most two pending tables alive.
"""
from __future__ import annotations

from queue import Empty, Full, Queue
import threading

from stockagent.data.ordered_parquet_stream import write_ordered_stream

_END = object()


class OrderedParquetSink:
    def __init__(self, path, schema, *, partition_rows, source_identity, write_budget,
                 before_commit=None, compression="zstd", consumer=None):
        self.path, self.schema = path, schema
        self.options = dict(partition_rows=partition_rows, source_identity=source_identity,
                            write_budget=write_budget, before_commit=before_commit,
                            compression=compression)
        self.queue = Queue(maxsize=2)
        self.finished = threading.Event()
        self.error = None
        self.result = None
        self.thread = None
        self.consumer = consumer

    def _batches(self):
        while True:
            item = self.queue.get()
            if item is _END:
                return
            if isinstance(item, BaseException):
                raise item
            yield item

    def _consume(self):
        try:
            self.result = (self.consumer(self._batches()) if self.consumer is not None else
                           write_ordered_stream(self._batches(), self.schema, self.path, **self.options))
        except BaseException as error:
            self.error = error
        finally:
            self.finished.set()

    def _put(self, item):
        while not self.finished.is_set():
            try:
                self.queue.put(item, timeout=.1)
                return
            except Full:
                pass
        if self.error is not None:
            raise self.error
        raise RuntimeError("ordered stream consumer stopped before producer EOF")

    def __enter__(self):
        if self.thread is not None:
            raise ValueError("ordered sink cannot be entered twice")
        self.thread = threading.Thread(target=self._consume, name="ordered-source-publisher", daemon=True)
        self.thread.start()
        return self

    def write_table(self, table, **_encoding_options):
        if self.thread is None:
            raise ValueError("ordered sink must be entered before writing")
        self._put(table)

    def __exit__(self, exc_type, exc, traceback):
        try:
            self._put(_END if exc is None else exc)
        except BaseException:
            if exc is None:
                raise
        finally:
            self.thread.join()
        if exc is None and self.error is not None:
            raise self.error
