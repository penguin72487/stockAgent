"""Read-only acceptance of the private research routes from each declared lane."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlsplit

from downloader.artifact_io import atomic_write_json

TOPICS = "/tw-day-trade/api/research-library?kind=topics&scope=market"
PAGES = ("/tw-day-trade/stock/", "/tw-day-trade/market/")


def _request(base, path, *, head=False, headers=()):
    origin = urlsplit(base)
    if (
        origin.scheme not in {"http", "https"}
        or not origin.hostname
        or origin.username
        or origin.password
        or origin.path not in ("", "/")
        or origin.query
        or origin.fragment
    ):
        raise ValueError(
            "expected an origin, without credentials, path, query or fragment"
        )
    args = [
        "curl",
        "--silent",
        "--show-error",
        "--compressed",
        "--max-time",
        "10",
        "--write-out",
        "\n%{http_code}",
    ]
    if head:
        args.append("--head")
    for name, value in headers:
        args.extend(("--header", f"{name}: {value}"))
    end = monotonic() + 20
    while True:
        r = subprocess.run(
            [*args, base.rstrip("/") + path], capture_output=True, timeout=12
        )
        body, _, code = r.stdout.rpartition(b"\n")
        if not r.returncode and code not in (b"000", b"502", b"503", b"504"):
            return int(code), body
        if monotonic() >= end:
            raise RuntimeError("research transport unavailable")
        sleep(0.4)


def verify_access(*, public, member, owner, lan=None):
    proofs = {}

    # Warm a real owner response, then read that exact URL through denied lanes.
    def accepted(tag, base):
        code, body = _request(base, TOPICS)
        row = json.loads(body)
        if code != 200 or row.get("scope") != "market" or not row.get("topics"):
            raise ValueError(tag + " had no real research menu")
        for page in PAGES:
            code, html = _request(base, page)
            if code != 200 or b'id="research-library"' not in html:
                raise ValueError(tag + " had no research page")
        proofs[tag] = {"menu": 200, "pages": len(PAGES), "topics": len(row["topics"])}

    accepted("owner_loopback", owner)
    if lan:
        status, body = _request(lan, "/_vpn/identity")
        record = json.loads(body)
        if status != 200 or (
            record.get("authentication"),
            record.get("role"),
            record.get("device"),
        ) != ("trusted-lan", "owner", "LAN"):
            raise ValueError(
                "the observed private HTTPS request was not classified as 21FPenguin LAN"
            )
        accepted("router_lan", lan)
    for tag, base in (("public", public), ("member", member)):
        for path in (
            *PAGES,
            TOPICS,
            "/tw-day-trade/api/stock-score-attribution",
            "/tw-day-trade/api/stock-signal-versions",
        ):
            code, body = _request(base, path)
            if code != 403 or json.loads(body).get("error") not in {
                "access_denied",
                "personal_research_denied",
            }:
                raise ValueError(tag + " did not deny private research")
        code, body = _request(base, TOPICS, head=True)
        controls = {
            v.strip()
            for line in body.lower().splitlines()
            if line.startswith(b"cache-control:")
            for v in line.split(b":", 1)[1].split(b",")
        }
        if code != 403 or b"no-store" not in controls:
            raise ValueError(tag + " denial cache policy differs")
        proofs[tag] = {"denied_get": 5, "head": 403, "cache": "no-store"}
    return proofs


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("public", "member", "owner", "lan"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError("preserve the previous acceptance")
    proof = verify_access(
        public=args.public, member=args.member, owner=args.owner, lan=args.lan
    )
    atomic_write_json(args.output, proof, durable=True)
    print("verified owner and router LAN; public and ordinary member denied")
