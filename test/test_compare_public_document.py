"""Only synthetic document pairs. No network or browser."""

from hashlib import sha256
import json
import subprocess
import sys
import unittest

from scripts import compare_public_document as cli
from scripts.compare_public_document import compare_document, MAX_BYTES

HEAD = '<html><head><script src="preserved"></script></head><body>頁面'.encode()
TAIL = b"</body>\n</html>\n"
BASE = HEAD + TAIL


def sha(value):
    return sha256(value).hexdigest()


class DocumentTest(unittest.TestCase):
    def compare(self, want, data, expected=BASE):
        result = compare_document(expected, data)
        self.assertEqual(
            set(result),
            {
                "schema",
                "kind",
                "identical",
                "expected_sha256",
                "received_sha256",
                "expected_bytes",
                "received_bytes",
                "insertion",
                "acceptance",
                "origin_verified",
            },
        )
        self.assertIs(result["acceptance"], False)
        self.assertIs(result["origin_verified"], False)
        self.assertEqual(result["schema"], 1)
        self.assertEqual(result["kind"], want)
        self.assertIs(result["identical"], data == expected)
        for field, value in (("expected", expected), ("received", data)):
            self.assertEqual(result[field + "_sha256"], sha(value))
            self.assertEqual(result[field + "_bytes"], len(value))
        if want != "insertion_before_body":
            self.assertIsNone(result["insertion"])
        return result

    def added(self, fragment, head=HEAD, tail=TAIL):
        result = self.compare(
            "insertion_before_body", head + fragment + tail, head + tail
        )
        part = result["insertion"]
        self.assertEqual(
            (part["offset"], part["bytes"], part["sha256"]),
            (len(head), len(fragment), sha(fragment)),
        )
        self.assertEqual(
            set(part),
            {
                "bytes",
                "offset",
                "sha256",
                "script_count",
                "iframe_count",
                "src_count",
                "inline_count",
                "script_src_count",
                "script_text_count",
                "inline_script_count",
                "iframe_src_count",
                "iframe_srcdoc_count",
            },
        )
        self.assertTrue(
            all(type(v) is int and v >= 0 for k, v in part.items() if k != "sha256")
        )
        return part

    def test_identical_is_only_a_byte_fact(self):
        self.compare("identical", BASE)
        self.compare("identical", b"\x00", b"\x00")
        big = b"B" * MAX_BYTES
        self.compare("identical", big, big)

    def test_mixed_elements_and_no_reflection(self):
        fragment = (
            b'<!--<iframe src="unused"></iframe>--><DIV id="forbidden-attribute">'
            b'<ScRiPt defer SrC="/forbidden-path"></script>'
            b'<script>let text="<iframe src=forbidden-marker>";</script>'
            b'<IFRAME src="https://hidden.invalid/path?q=do-not-emit"></IFRAME>'
            b'<iframe srcdoc="&lt;script&gt;forbidden&lt;/script&gt;"></iframe>'
            b'<script> </script><IMG SRC="outside-counts" /></DIV>'
        )
        a = self.added(fragment)
        self.assertEqual(
            (a["script_count"], a["iframe_count"], a["src_count"], a["inline_count"]),
            (3, 2, 2, 2),
        )
        self.assertEqual(
            (
                a["script_src_count"],
                a["script_text_count"],
                a["inline_script_count"],
                a["iframe_src_count"],
                a["iframe_srcdoc_count"],
            ),
            (1, 1, 1, 1, 1),
        )
        text = json.dumps(a)
        for token in (
            "forbidden",
            "https",
            "invalid",
            "do-not-emit",
            "outside-counts",
            "preserved",
        ):
            self.assertNotIn(token, text)

    def test_src_presence_is_not_execution(self):
        a = self.added(b'<script src="">body</script><iframe src srcdoc=""></iframe>')
        self.assertEqual(
            (
                a["src_count"],
                a["inline_script_count"],
                a["script_text_count"],
                a["inline_count"],
            ),
            (2, 0, 1, 1),
        )

    def test_fixed_anchor_instead_of_greedy_common_prefix(self):
        # The extra '<' is also the first byte of the original trailing tag.
        a = self.added(b"<script>x</script>")
        b = self.added(b"<script>y</script>")
        self.assertEqual(a["bytes"], b["bytes"])
        self.assertNotEqual(a["sha256"], b["sha256"])
        self.assertEqual(a["offset"], len(HEAD))
        self.added(b" &amp; text ", tail=b"</body>\r\n</html>\r\n")
        self.added(b"<br>", tail=b"</body>")

    def test_other_edits_or_ambiguous_markers(self):
        for actual in (
            HEAD[:-1] + TAIL,
            BASE + b"tail",
            b"prefix" + BASE,
            HEAD + b"<script></script>" + TAIL + b"\n",
            BASE.replace(b"<head>", b"<head>+") + b"+",
            HEAD.replace(b"preserved", b"changed") + b"text" + TAIL,
            HEAD + b"</body>" + TAIL,
            HEAD + b"</BODY >" + TAIL,
        ):
            self.compare("mismatch", actual)
        for expected in (
            b"<html>",
            b"<body></body></body>",
            b"<body></body><!--late-->",
            b"<!--not a closing tag </body>",
            b"<script>raw </body>",
        ):
            self.compare(
                "mismatch",
                expected.replace(b"</body>", b"extra</body>")
                if b"</body>" in expected
                else expected + b"extra",
                expected,
            )

    def test_partial_fragment_mismatch(self):
        for fragment in (
            b"\xff",
            b"\0",
            b"<!--",
            b"<script>",
            b"</script>",
            b"<iframe/>",
            b"<div></span>",
            b"<!doctype html>",
            b"<body></body>",
            b"<body>",
            b"<script Src='a' src='b'></script>",
            b"<script/><iframe></iframe>",
            b"<i>" * 257 + b"</i>" * 257,
            b"<br>" * 16385,
        ):
            self.compare("mismatch", HEAD + fragment + TAIL)

    def test_types_limit_and_empty_refused_without_echo(self):
        for bad in (
            "secret-marker",
            b"",
            None,
            1,
            bytearray(b"a"),
            memoryview(b"a"),
            b"a" * (MAX_BYTES + 1),
        ):
            for pair in ((bad, BASE), (BASE, bad)):
                with self.assertRaises(ValueError) as cm:
                    compare_document(*pair)
                self.assertEqual(
                    str(cm.exception), "Expected bounded nonempty byte strings."
                )

    def run_cli(self, payload, wanted=BASE, pin=None):
        command = [
            sys.executable,
            "-B",
            "-I",
            "-S",
            cli.__file__,
            "--expected-bytes",
            str(len(wanted)),
            "--expected-sha256",
            pin or sha(wanted),
        ]
        return subprocess.run(command, input=payload, capture_output=True, timeout=10)

    def test_cli_difference_has_separate_status_and_never_echoes_raw_bytes(self):
        for reply, code in [
            (BASE, 0),
            (HEAD + b"<script>secret-text</script>" + TAIL, 3),
            (b"unexpected secret-text", 3),
        ]:
            proc = self.run_cli(BASE + reply)
            self.assertEqual(proc.returncode, code)
            self.assertFalse(proc.stderr)
            self.assertEqual(json.loads(proc.stdout), compare_document(BASE, reply))
            self.assertNotIn(b"secret-text", proc.stdout)
            self.assertNotIn(b"preserved", proc.stdout)

    def test_cli_refuses_unbound_or_out_of_range_documents(self):
        for data, pin in [
            (BASE[:-1], None),
            (BASE, None),
            (BASE + BASE, "0" * 64),
            (BASE + BASE, "wrong"),
            (BASE + b"x" * (MAX_BYTES + 1), None),
        ]:
            proc = self.run_cli(data, pin=pin)
            self.assertEqual(proc.returncode, 2)
            self.assertFalse(proc.stdout)
            self.assertNotIn(b"preserved", proc.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
