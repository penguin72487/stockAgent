"""Synthetic producer-side checks without telemetry, host data or third-party packages."""

from copy import deepcopy
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import runpy
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import analyze_epoch_projection as audit
from scripts import project_epoch_prefixes as reader


def paired(n):
    samples = runpy.run_path(str(Path(__file__).with_name("test_epoch_projection.py")))
    data = samples["native"](samples["synthetic"](end=n))
    for row in data["curve"]["values"]:
        row.update(synthetic_only="private sentinel", scheduler_s=0.25, gc_s=0.25)
    return tuple(
        b"".join(audit.encode(row) + b"\n" for row in data[k]["values"])
        for k in ("timing", "curve")
    )


def seal(timing, curve, n, contract):
    def pin(value):
        return dict(bytes=len(value), count=n, sha256=sha256(value).hexdigest())

    return dict(
        contract=contract, fold=12, current=n + 1, timing=pin(timing), curve=pin(curve)
    )


class PrefixReader(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.w, cls.c = paired(123)
        cls.pin = seal(cls.w, cls.c, 123, reader.V2)

    def test_match_each_contract_and_analyze_once(self):
        for version in (reader.V1, reader.V2):
            with self.subTest(version=version):
                params = dict(
                    fold=12,
                    current=124,
                    expected_prefixes=dict(self.pin, contract=version),
                    audit=audit,
                )
                w, c = BytesIO(self.w), BytesIO(self.c)
                projected = reader.project_streams(w, c, **params)
                self.assertFalse(w.closed or c.closed)
                self.assertEqual((w.tell(), c.tell()), (len(self.w), len(self.c)))
                self.assertEqual(projected["timing"]["values"][0][0], 4)
                self.assertEqual(projected["curve"]["values"][-1]["epoch"], 123)
                for key in (
                    b"private sentinel",
                    b"synthetic_only",
                    b"scheduler_s",
                    b"gc_s",
                ):
                    self.assertNotIn(key, audit.encode(projected))
                with patch.object(audit, "analyze", wraps=audit.analyze) as analyze:
                    result = reader.analyze_streams(
                        BytesIO(self.w), BytesIO(self.c), **params
                    )
                    analyze.assert_called_once()
                    self.assertEqual(analyze.call_args.args, (projected,))
                self.assertEqual(result, audit.analyze(projected))
                self.assertEqual(
                    result["folds"][0]["coverage"]["explicit_pair_rows"], 120
                )

    def reject(self, w, c, pins, *, module=audit, before=False):
        for fn in (reader.project_streams, reader.analyze_streams):
            left, right = BytesIO(w), BytesIO(c)
            with self.assertRaises(ValueError) as caught:
                fn(
                    left,
                    right,
                    expected_prefixes=pins,
                    fold=12,
                    current=124,
                    audit=module,
                )
            self.assertIsNone(caught.exception.__context__)
            self.assertNotIn("sentinel", str(caught.exception))
            if before:
                self.assertEqual((left.tell(), right.tell()), (0, 0))

    def test_refuse_drift_even_if_whitelist_size_unchanged(self):
        other = SimpleNamespace(**vars(audit))
        other.OTHER = (audit.OTHER - {"cuda_sync_s"}) | {"synthetic_only"}
        self.reject(self.w, self.c, self.pin, module=other, before=True)

    def test_bound_scope_and_length_before_input(self):
        for field, value in (("fold", 13), ("current", 123), ("contract", "automatic")):
            self.reject(self.w, self.c, dict(self.pin, **{field: value}), before=True)
        unversioned = dict(self.pin)
        del unversioned["contract"]
        self.reject(self.w, self.c, unversioned, before=True)
        for stream, cap in (("timing", 2 << 20), ("curve", 24 << 20)):
            pin = deepcopy(self.pin)
            pin["contract"] = reader.V1
            pin[stream]["bytes"] = cap + 1
            self.reject(self.w, self.c, pin, before=True)

    def test_check_discarded_rows_and_unselected_bytes(self):
        c = self.c.replace(b"private sentinel", b"private Sentinel", 1)
        self.assertNotEqual(c, self.c)
        self.reject(self.w, c, self.pin)
        shifted = self.c.replace(b'"epoch":1,', b'"epoch":2,', 1)
        self.assertNotEqual(shifted, self.c)
        self.reject(self.w, shifted, seal(self.w, shifted, 123, reader.V2))
        self.reject(self.w, self.c + b"\n", self.pin)
        self.reject(self.w, self.c[:-1], self.pin)

    def test_v2_rejects_nonfinite_even_when_not_projected(self):
        for literal in (b"1e999", b"NaN"):
            c = self.c.replace(b'"private sentinel"', literal, 1)
            self.assertNotEqual(c, self.c)
            self.reject(self.w, c, seal(self.w, c, 123, reader.V2))

    def test_late_read_failure_does_not_report_or_echo(self):
        class Broken(BytesIO):
            def read(self, size):
                raise RuntimeError("private sentinel")

        for fn in (reader.project_streams, reader.analyze_streams):
            with patch.object(audit, "analyze", wraps=audit.analyze) as analyze:
                with self.assertRaises(ValueError) as caught:
                    fn(
                        BytesIO(self.w),
                        Broken(self.c),
                        expected_prefixes=self.pin,
                        fold=12,
                        current=124,
                        audit=audit,
                    )
                analyze.assert_not_called()
            self.assertIsNone(caught.exception.__context__)
            self.assertNotIn("sentinel", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
