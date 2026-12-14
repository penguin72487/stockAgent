"""Compare the bytes of one main-document response with its trusted projection.

On stdin, concatenate the trusted projection and the response bytes. Supply
an independently pinned length and SHA-256 for the first document. Exit 0
for identical bytes, 3 for differences and 2 for invalid inputs. A byte match
does not verify either endpoint. Only summary values are printed.
"""

import argparse
import hashlib
from html.parser import HTMLParser
import json
import re
import sys

MAX_BYTES = 2_000_000
BODY = re.compile(rb"</body(?=[\s/>])", re.IGNORECASE)
TAIL = re.compile(rb"</body>[ \r\n\t\f]*(?:</html>[ \r\n\t\f]*)?")
VOID = frozenset(
    "area base br col embed hr img input link meta param source track wbr".split()
)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


class _End(HTMLParser):
    """Confirm the byte marker is a parsed closing tag, not script/comment text."""

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.end_tags = 0

    def handle_endtag(self, tag):
        if tag == "body":
            self.end_tags += 1


class _Counts(HTMLParser):
    """Literal fragment markup only. Do not execute or interpret inline code."""

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.stack = []
        self.scripts = self.frames = self.script_src = self.frame_src = self.srcdoc = 0
        self.inline = self.script_text = 0
        self.has_src = self.has_text = False
        self.tags = 0

    def handle_starttag(self, tag, attrs):
        self.tags += 1
        if (
            tag in {"body", "html", "head"}
            or len(self.stack) >= 256
            or self.tags > 16384
        ):
            raise ValueError
        if tag not in VOID:
            self.stack.append(tag)
        if tag not in ("script", "iframe"):
            return
        names = [name for name, _ in attrs]
        if len(names) != len(set(names)):
            raise ValueError
        if tag == "script":
            self.scripts += 1
            self.has_src = "src" in names
            self.script_src += self.has_src
            self.has_text = False
        else:
            self.frames += 1
            self.frame_src += "src" in names
            self.srcdoc += "srcdoc" in names

    def handle_startendtag(self, tag, attrs):
        if tag not in VOID:
            raise ValueError
        self.handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if not self.stack or self.stack.pop() != tag:
            raise ValueError
        if tag == "script" and self.has_text:
            self.script_text += 1
            self.inline += not self.has_src

    def handle_data(self, data):
        if self.stack and self.stack[-1] == "script":
            self.has_text = self.has_text or bool(data.strip())
        elif "<" in data:
            # A partial markup token was returned as text.
            raise ValueError

    def handle_decl(self, decl):
        raise ValueError

    def handle_pi(self, data):
        raise ValueError

    def unknown_decl(self, data):
        raise ValueError

    def report(self):
        if self.stack:
            raise ValueError
        return dict(
            script_count=self.scripts,
            iframe_count=self.frames,
            src_count=self.script_src + self.frame_src,
            inline_count=self.inline + self.srcdoc,
            script_src_count=self.script_src,
            inline_script_count=self.inline,
            script_text_count=self.script_text,
            iframe_src_count=self.frame_src,
            iframe_srcdoc_count=self.srcdoc,
        )


def _parse(parser, data):
    if b"\0" in data:
        raise ValueError
    parser.feed(data.decode("utf-8"))
    parser.close()
    return parser


def _insertion(expected, received):
    offset = expected.find(b"</body>")
    if (
        offset < 0
        or not TAIL.fullmatch(expected, offset)
        or len(BODY.findall(expected)) != 1
        or len(BODY.findall(received)) != 1
    ):
        return None
    if not received.startswith(expected[:offset]) or not received.endswith(
        expected[offset:]
    ):
        return None
    fragment = received[offset : offset + len(received) - len(expected)]
    try:
        if (
            _parse(_End(), expected).end_tags != 1
            or _parse(_End(), received).end_tags != 1
        ):
            return None
        counts = _parse(_Counts(), fragment).report()
    except (ValueError, AssertionError, RecursionError, OverflowError, IndexError):
        return None
    return dict(offset=offset, bytes=len(fragment), sha256=_sha(fragment), **counts)


def compare_document(expected: bytes, received: bytes) -> dict:
    """An exact byte comparison, or a single anchored, contiguous added region.

    src counts script/iframe tags with that attribute, even if empty. Inline
    counts nonblank script text without src, plus iframe srcdoc attributes.
    Opaque scripts, srcdoc and strings are not recursively interpreted.
    """
    if any(
        type(data) is not bytes or not 0 < len(data) <= MAX_BYTES
        for data in (expected, received)
    ):
        raise ValueError("Expected bounded nonempty byte strings.")
    equal = expected == received
    insertion = (
        _insertion(expected, received) if len(received) > len(expected) else None
    )
    kind = (
        "identical" if equal else "insertion_before_body" if insertion else "mismatch"
    )
    return dict(
        schema=1,
        kind=kind,
        identical=equal,
        expected_sha256=_sha(expected),
        received_sha256=_sha(received),
        expected_bytes=len(expected),
        received_bytes=len(received),
        insertion=insertion,
        acceptance=False,
        origin_verified=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--expected-bytes", type=int, required=True)
    parser.add_argument("--expected-sha256", required=True)
    args = parser.parse_args()
    count = args.expected_bytes
    try:
        if not 0 < count <= MAX_BYTES or not re.fullmatch(
            "[0-9a-f]{64}", args.expected_sha256
        ):
            raise ValueError
        stream = sys.stdin.buffer
        expected = stream.read(count)
        if len(expected) != count or _sha(expected) != args.expected_sha256:
            raise ValueError
        result = compare_document(expected, stream.read(MAX_BYTES + 1))
    except (ValueError, OSError):
        parser.exit(2, "Invalid input or inconsistent projection.\n")
    print(json.dumps(result, sort_keys=True))
    return 0 if result["identical"] else 3


if __name__ == "__main__":
    sys.exit(main())
