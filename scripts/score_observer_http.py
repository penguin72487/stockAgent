"""Exact private readback: record the HTTP boundary before decoding evidence."""
from __future__ import annotations

from time import monotonic, sleep


class ReadbackFailure(ValueError):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def get_object(client, url, attempts, *, timeout_ms=20000, clock=monotonic, pause=sleep):
    """GET only; stop immediately on denial, redirect, source or schema errors.

    One total wall budget, not a new timeout per attempt. A retry is not
    erasure of downtime: all earlier statuses remain in the private receipt.
    """
    from playwright.sync_api import Error as BrowserError
    deadline = clock() + timeout_ms / 1000.
    waits = (1., 2., 4., 5., 3.)
    for i in range(len(waits)+1):
        remaining = deadline-clock()
        if remaining <= 0:
            raise ReadbackFailure("readback_deadline")
        row = {"attempt": i+1}
        attempts.append(row)
        start = clock()
        try:
            response = client.get(url, timeout=max(1,int(remaining*1000)), max_redirects=0)
        except BrowserError as exc:
            # Only retry a broken connection, not TLS, authorization or a
            # browser programming error. Do not record URLs or response bodies.
            transient = any(term in str(exc) for term in ("ECONNRESET","ECONNREFUSED","socket hang up","ETIMEDOUT"))
            row.update(result="connection_error", elapsed_ms=round((clock()-start)*1000,2))
            if not transient:
                raise ReadbackFailure("transport_error") from exc
        else:
            try:
                status = response.status
                mime = response.headers.get("content-type","").split(";",1)[0].strip().lower()
                row.update(http=status, content_type=mime, elapsed_ms=round((clock()-start)*1000,2))
                if status == 200:
                    if mime != "application/json" and not mime.endswith("+json"):
                        raise ReadbackFailure("unexpected_content_type")
                    try:
                        body = response.json()
                    except (ValueError, UnicodeError) as exc:
                        raise ReadbackFailure("invalid_json") from exc
                    if not isinstance(body,dict):
                        raise ReadbackFailure("invalid_json_shape")
                    return body
                if status not in {502,503,504}:
                    raise ReadbackFailure("http_"+str(status))
            finally:
                response.dispose()
        if i >= len(waits) or deadline-clock() <= waits[i]:
            raise ReadbackFailure("temporarily_unavailable")
        pause(waits[i])
    raise AssertionError("unreachable")
