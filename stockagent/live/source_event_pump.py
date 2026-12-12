"""Continuously drain one inotify fd, including while the owner enrolls.

The actor alone modifies SQLite. A read barrier fences the kernel queue before
the actor takes a frame. Each fence drains the kernel bytes queued at its
capture point. Later arrivals remain queued for a later fence. Process death
invalidates the epoch; buffered events do not establish restart continuity.
"""
from array import array
import fcntl
import os
import queue
import select
import termios
import threading

READ_BYTES = 1024 * 1024

class EventPump:
    def __init__(self,fd):
        self.fd=fd;self.inbox=queue.SimpleQueue();self.requests=queue.SimpleQueue()
        self.read_pipe,self.write_pipe=os.pipe2(os.O_CLOEXEC|os.O_NONBLOCK)
        self.error=None;self.closed=False
        self.thread=threading.Thread(target=self._run,name='source-event-queue',daemon=True)
        self.thread.start()

    def _read_once(self, limit):
        try:
            value = os.read(self.fd, limit)
        except BlockingIOError:
            return 0
        if not value:
            raise RuntimeError('source event fd closed')
        self.inbox.put(value)
        return len(value)

    def _fence(self, request):
        # There is only one reader of the inotify fd. FIONREAD counts complete
        # queued inotify records, so reading at most this many bytes cannot
        # split a record or require a continuously writing producer to idle.
        queued = array('i', [0])
        fcntl.ioctl(self.fd, termios.FIONREAD, queued, True)
        remaining = queued[0]
        if remaining < 0:
            raise RuntimeError('invalid source event queue size')
        while remaining:
            size = self._read_once(min(remaining, READ_BYTES))
            if not size:
                raise RuntimeError('source event queue lost bytes within a fence')
            remaining -= size
        # A sentinel also bounds the actor's read from the userspace queue.
        # Otherwise later arrivals can prolong that read, even after the
        # kernel fence completed.
        self.inbox.put(request)
        request.set()

    def _run(self):
        try:
            while True:
                ready,_,_=select.select([self.fd,self.read_pipe],[],[])
                if self.read_pipe in ready:
                    while True:
                        try:
                            if not os.read(self.read_pipe,65536):return
                        except BlockingIOError:break
                    while True:
                        try:request=self.requests.get_nowait()
                        except queue.Empty:break
                        if request is None:return
                        self._fence(request)
                if self.fd in ready:
                    # Give pending control requests a turn between batches.
                    self._read_once(READ_BYTES)
        except BaseException as error:
            self.error=error
        finally:
            while True:
                try:request=self.requests.get_nowait()
                except queue.Empty:break
                if request is not None:request.set()

    def barrier(self):
        if self.closed:raise RuntimeError('source event pump closed')
        if self.error is not None:raise self.error
        request=threading.Event();self.requests.put(request);os.write(self.write_pipe,b'b')
        while not request.wait(.1):
            if not self.thread.is_alive():raise RuntimeError('source event pump stopped')
        if self.error is not None:raise self.error
        values=[]
        while True:
            part = self.inbox.get_nowait()
            if part is request:
                return values
            values.append(part)

    def close(self):
        if self.closed:return
        self.closed=True;self.requests.put(None)
        try:os.write(self.write_pipe,b'q')
        except OSError:pass
        self.thread.join()
        os.close(self.read_pipe);os.close(self.write_pipe)
