"""Exercise a real Caddy on disposable loopback listeners; never reuse its live admin."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from uuid import uuid4
from unittest import SkipTest


def _request(port, path, method="GET", timeout=20):
    conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def test_native_public_reader_reconnects_before_headers_and_preserves_real_503():
    binary = os.environ.get("STOCKAGENT_CADDY_TEST_BINARY") or shutil.which("caddy")
    if not binary:
        raise SkipTest(
            "set STOCKAGENT_CADDY_TEST_BINARY to test the installed Caddy binary"
        )
    if os.name != "nt" and str(binary).lower().endswith(".exe"):
        # The fixture, including refused ephemeral ports, must live in the
        # same network namespace as Caddy; mirrored WSL binds are forwarded
        # asynchronously. Use only the native interpreter for this fixture.
        native = os.environ.get("STOCKAGENT_CADDY_TEST_PYTHON")
        if not native:
            raise SkipTest(
                "set STOCKAGENT_CADDY_TEST_PYTHON for the Windows loopback fixture"
            )

        def host_path(path):
            return subprocess.check_output(
                ["wslpath", "-w", str(path)], text=True
            ).strip()

        native_run = subprocess.run(
            [
                native,
                "-I",
                "-B",
                "-c",
                "import os,runpy,sys; os.environ['STOCKAGENT_CADDY_TEST_BINARY']=sys.argv[1]; "
                "runpy.run_path(sys.argv[2])['test_native_public_reader_reconnects_before_headers_and_preserves_real_503']()",
                host_path(binary),
                host_path(Path(__file__).resolve()),
            ],
            timeout=50,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        assert native_run.returncode == 0, native_run.stdout.decode(errors="replace")
        return
    template = (
        Path(__file__).resolve().parents[1] / "deploy/caddy/Caddyfile.windows"
    ).read_text()
    snippet = template.split("(public_reader_handoff) {", 1)[1].split("}", 1)[0]
    token = uuid4().hex
    requests = []

    class Origin(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((self.command, self.path))
            self.send_response(503 if self.path == "/waiting" else 200)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(
                    b"waiting_source" if self.path == "/waiting" else token.encode()
                )

        do_HEAD = do_GET

        def log_message(self, *args):
            pass

    with ExitStack() as stack:
        # Hold all three distinct ports until use. Binding without listen()
        # exercises an actual TCP refusal; the real origin starts later.
        def reserve():
            stream = stack.enter_context(socket.socket())
            stream.bind(("127.0.0.1", 0))
            return stream, stream.getsockname()[1]

        held_origin, origin = reserve()
        held_site, site = reserve()
        held_admin, admin = reserve()
        held_admin.close()
        held_site.close()
        config = f"""{{
    admin 127.0.0.1:{admin}
    persist_config off
    auto_https off
}}
(public_reader_handoff) {{{snippet}}}
http://127.0.0.1:{site} {{
    respond /fixture-{token} "{token}"
    @write_methods not method GET HEAD
    respond @write_methods 405
    reverse_proxy /no-retry 127.0.0.1:{origin}
    reverse_proxy 127.0.0.1:{origin} {{
        import public_reader_handoff
    }}
}}
"""
        log = stack.enter_context(tempfile.TemporaryFile())
        proc = subprocess.Popen(
            [binary, "run", "--config", "-", "--adapter", "caddyfile"],
            stdin=subprocess.PIPE,
            stdout=log,
            stderr=log,
        )
        verified = False
        try:
            proc.stdin.write(config.encode())
            proc.stdin.close()
            until = time.monotonic() + 12
            while time.monotonic() < until and proc.poll() is None:
                try:
                    if _request(site, f"/fixture-{token}", timeout=0.5) == (
                        200,
                        token.encode(),
                    ):
                        verified = True
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            if not verified:
                log.seek(0)
                raise AssertionError(
                    "isolated Caddy failed to start: "
                    + log.read(2500).decode(errors="replace")
                )
            assert _request(site, "/no-retry")[0] == 502
            with ThreadPoolExecutor(max_workers=2) as pool:
                get = pool.submit(_request, site, "/signals")
                head = pool.submit(_request, site, "/history", "HEAD")
                time.sleep(1.35)
                assert not get.done() and not head.done()
                held_origin.close()
                backend = stack.enter_context(
                    ThreadingHTTPServer(("127.0.0.1", origin), Origin)
                )
                thread = threading.Thread(target=backend.serve_forever, daemon=True)
                thread.start()
                stack.callback(backend.shutdown)
                assert get.result(timeout=10) == (200, token.encode())
                assert head.result(timeout=10) == (200, b"")
            assert _request(site, "/waiting") == (503, b"waiting_source")
            assert _request(site, "/signals", "POST")[0] == 405
            assert sorted(requests) == [
                ("GET", "/signals"),
                ("GET", "/waiting"),
                ("HEAD", "/history"),
            ]
        finally:
            if verified:
                try:
                    _request(admin, "/stop", "POST", timeout=2)
                except OSError:
                    pass
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
