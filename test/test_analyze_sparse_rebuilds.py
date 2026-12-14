"""Bounded canonical log inputs only. No runtime device or live training access."""

import hashlib
from io import BytesIO
import json
import subprocess
import sys
import unittest

from scripts import analyze_sparse_rebuilds as audit

START = b"[Train [2011]] folds=1 pending=1\n"
LOOP = b"[Train [2011]] validation interval=1 epoch(s)\n"
STOP = b"[Train [2011]] early stop at epoch 3: no improvement\n"
FINAL = b"[Train [2011] fold 1 final-test]: backtest chunk 1/5\n"


def block(i, *, n=3, features=8, compact=False, origin="source_build"):
    size = 8 * 2 + 4 + n * (6 if compact else 8)
    return (
        f"[sparse-source] dates={i}:{i + 1} nnz={n} origin={origin} logical_cells={2 * features} "
        f"resident_bytes={20 + 8 * n} payload_bytes={size} contract={audit.CONTRACT.decode()}\n"
    ).encode()


def read(data, *, features=8, budget=None):
    return audit.analyze(
        BytesIO(data), symbols=2, features=features, workers=2, host_bytes=budget
    )


class Projection(unittest.TestCase):
    def test_mixed_boundary_never_leaks_confidence_into_adjacent_window(self):
        mixed = block(2)[:-1] + STOP
        data = LOOP + block(0) + mixed + LOOP + block(1)
        state = read(data, budget=64)
        self.assertEqual(state["noncanonical_sparse_markers"], 1)
        a, b = state["training_windows"]
        self.assertTrue(a["replay_partial"])
        self.assertNotIn("merged_stream_lru", a)
        self.assertFalse(b["replay_partial"])
        data = (
            LOOP + block(0) + block(2)[:-1] + LOOP.replace(b"2011", b"2013") + block(1)
        )
        a, b = read(data, budget=64)["training_windows"]
        self.assertTrue(a["boundary_uncertain"] and b["boundary_uncertain"])
        self.assertNotIn("merged_stream_lru", a)
        self.assertNotIn("merged_stream_lru", b)

    def test_cli_forces_explicit_replay_on_ambiguous_fragment(self):
        base = [
            sys.executable,
            "-I",
            "-S",
            "-B",
            audit.__file__,
            "--symbols",
            "2",
            "--features",
            "12",
            "--workers",
            "1",
            "--host-bytes",
            "40",
        ]
        raw = block(0, n=4, features=12, compact=True)
        log = LOOP + raw + b"unknown " + raw + raw

        def result(args):
            return subprocess.run(
                base + args, input=log, capture_output=True, timeout=10
            )

        fail = result([])
        self.assertEqual((fail.returncode, fail.stdout), (2, b""))
        self.assertNotIn(b"unknown", fail.stderr)
        for opt in ([], ["--partial-replay"]):
            out = result(["--payload-columns", "int16", *opt])
            self.assertEqual(out.returncode, 0)
            d = json.loads(out.stdout)
            self.assertEqual(d["limits"]["partial_replay_requested"], bool(opt))
            self.assertEqual("merged_stream_lru" in d["training_windows"][0], bool(opt))

    def test_ambiguous_shape_requires_independent_column_width_or_more_evidence(self):
        msg = block(0, n=4, features=12, compact=True)
        log = LOOP + msg * 2

        def run(sym, dim, source=log, **kwargs):
            return audit.analyze(
                BytesIO(source),
                symbols=sym,
                features=dim,
                workers=1,
                host_bytes=40,
                **kwargs,
            )

        for dims in [(2, 12), (1, 24)]:
            with self.subTest(dims=dims), self.assertRaises(ValueError):
                run(*dims)
        real = run(2, 12, payload_columns="int16")
        self.assertEqual(real["observed"]["compact_bytes"], 44)
        self.assertEqual(real["training_windows"][0]["merged_stream_lru"]["hits"], 0)
        self.assertEqual(real["payload_columns"], "int16")
        self.assertFalse(real["limits"]["source_provenance_verified"])
        self.assertEqual(
            run(2, 12, log + block(1, features=12))["observed"]["uploads"], 3
        )
        with self.assertRaises(ValueError):
            run(2, 12, payload_columns="int32")
        with self.assertRaises(ValueError):
            run(1, 24, payload_columns="int16")

    def test_partial_marker_omits_unearned_hits_in_this_window_only(self):
        data = (
            LOOP
            + block(0)
            + b"partial "
            + block(1)
            + block(0)
            + STOP
            + LOOP
            + block(0) * 2
        )
        report = read(data, budget=38)
        self.assertEqual(report["schema_version"], 2)
        early, late = report["training_windows"]
        self.assertNotIn("merged_stream_lru", early)
        self.assertEqual(early["omitted_markers"], 1)
        self.assertEqual(late["merged_stream_lru"]["hits"], 1)
        self.assertEqual(late["end_reason"], "end_of_input")
        self.assertEqual(report["observed"]["uploads"], 4)
        self.assertFalse(report["limits"]["complete_phase_coverage"])
        explicit = audit.analyze(
            BytesIO(data),
            symbols=2,
            features=8,
            workers=2,
            host_bytes=38,
            partial_replay=True,
        )
        self.assertEqual(
            explicit["training_windows"][0]["merged_stream_lru"]["hits"], 1
        )
        self.assertTrue(explicit["training_windows"][0]["replay_partial"])

    def test_partial_tail_or_intervening_fold_output_cannot_define_finished_loop(self):
        cue = b"[Fold 1] best val improved at epoch 1; writing full fold artifacts from current checkpoint\n"
        log = START + LOOP + block(0) + cue + FINAL + block(1) + block(0) + STOP
        report = read(log, budget=38)
        self.assertEqual(report["observed"]["uploads"], 3)
        self.assertEqual(report["interim_artifact_notices"], 1)
        self.assertEqual(report["outside_windows"], 2)
        (window,) = report["training_windows"]
        self.assertEqual(window["interim_artifact_notices"], 1)
        self.assertTrue(window["replay_partial"])
        self.assertNotIn("merged_stream_lru", window)
        (window,) = read(LOOP + block(0) + block(1)[:-1], budget=38)["training_windows"]
        self.assertEqual(window["omitted_markers"], 1)
        self.assertNotIn("merged_stream_lru", window)

    def test_declared_column_modes_and_invalid_options(self):
        for data, opts in [
            (block(0), dict(partial_replay=1)),
            (block(0), dict(payload_columns="other")),
            (block(0), dict(payload_columns="int16")),
            (block(0, compact=True), dict(payload_columns="int32")),
            (LOOP + block(0) + STOP.replace(b"2011", b"2020"), {}),
        ]:
            with self.subTest(opts=opts), self.assertRaises(ValueError):
                audit.analyze(BytesIO(data), symbols=2, features=8, workers=2, **opts)
        self.assertEqual(read(block(0, n=0))["observed"]["compact_bytes"], 20)
        with self.assertRaises(ValueError):
            audit.analyze(
                BytesIO(block(0, features=32769, n=0)),
                symbols=2,
                features=32769,
                workers=2,
                payload_columns="int16",
            )

    def test_merged_order_is_never_worker_evidence(self):
        log = START + LOOP + LOOP + (block(0) + block(1)) * 3 + STOP + FINAL + block(2)
        report = read(log, budget=76)
        self.assertEqual(hashlib.sha256(log).hexdigest(), report["sha256"])
        self.assertEqual(report["outside_windows"], 1)
        self.assertEqual(report["observed"]["uploads"], 7)
        self.assertEqual(report["observed"]["compact_bytes"], 114)
        self.assertEqual(report["observed"]["int32_bytes"], 132)
        self.assertEqual(
            report["one_copy_each_worker"]["observed_union_payload_bytes"], 228
        )
        (window,) = report["training_windows"]
        self.assertEqual(window["merged_stream_lru"]["hits"], 4)
        self.assertFalse(report["limits"]["per_worker_order_verified"])
        self.assertFalse(report["limits"]["hit_rate_measured"])
        self.assertFalse(report["limits"]["deployment_authorized"])
        other = read(log, budget=75)["training_windows"][0]["merged_stream_lru"]
        self.assertEqual(
            (other["hits"], other["misses"], other["evictions"]), (0, 6, 5)
        )

    def test_no_reuse_across_windows_or_in_final_scan(self):
        for end in (STOP, FINAL, START):
            report = read(LOOP + block(1) + end + block(1) + LOOP + block(1), budget=64)
            self.assertEqual(report["outside_windows"], 1)
            self.assertEqual(
                [v["merged_stream_lru"]["hits"] for v in report["training_windows"]],
                [0, 0],
            )

    def test_ordered_eviction_and_oversized_block(self):
        report = read(
            LOOP
            + block(1)
            + block(2)
            + block(1)
            + block(3)
            + block(4, n=16)
            + block(1),
            budget=76,
        )
        result = report["training_windows"][0]["merged_stream_lru"]
        self.assertEqual(
            (result["hits"], result["misses"], result["evictions"], result["skips"]),
            (2, 4, 1, 1),
        )
        self.assertEqual(result["peak_bytes"], 76)

    def test_incomplete_or_mixed_log_does_not_hide_uncertainty(self):
        report = read(block(1) + b"noisy " + block(1) + block(1)[:-1])
        self.assertEqual(report["noncanonical_sparse_markers"], 1)
        self.assertTrue(report["incomplete_tail"])
        mixed = read(block(0) + block(1)[:-1] + block(2))
        self.assertEqual(
            (mixed["noncanonical_sparse_lines"], mixed["noncanonical_sparse_markers"]),
            (1, 2),
        )
        self.assertFalse(mixed["incomplete_tail"])
        self.assertEqual(mixed["observed"]["uploads"], 1)
        self.assertEqual(report["observed"]["uploads"], 1)
        self.assertEqual(report["training_windows"], [])

    def test_origin_and_compact_transfer_are_distinct_from_device_capacity(self):
        log = (
            LOOP
            + block(0)
            + block(0, compact=True, origin="verified_host")
            + block(1, origin="verified_disk")
        )
        view = read(log)["observed"]
        self.assertEqual(
            view["origins"], {"source_build": 1, "verified_host": 1, "verified_disk": 1}
        )
        self.assertEqual(
            (view["payload_bytes"], view["int32_bytes"], view["compact_bytes"]),
            (126, 88, 76),
        )
        self.assertNotIn("merged_stream_lru", view)

    def test_int16_last_valid_index_and_wider_fallback(self):
        for width, size in ((32768, 38), (32769, 44)):
            self.assertEqual(
                read(block(0, features=width), features=width)["observed"][
                    "compact_bytes"
                ],
                size,
            )
        with self.assertRaises(ValueError):
            read(block(0, compact=True, features=32769), features=32769)

    def test_reject_contradictory_dimensions_duplicate_weights_and_overlap(self):
        invalid = [
            block(0, features=7),
            block(0, n=17),
            block(0) + block(0, n=4),
            block(0).replace(b"resident_bytes=44", b"resident_bytes=42"),
            block(0).replace(b"payload_bytes=44", b"payload_bytes=40"),
            block(0)
            + block(0)
            .replace(b"0:1", b"0:2")
            .replace(b"cells=16", b"cells=32")
            .replace(b"bytes=44", b"bytes=60"),
            b"x" * (audit.MAX_LINE + 1),
            b"",
            b"unrelated\n",
        ]
        for sample in invalid:
            with self.subTest(size=len(sample)), self.assertRaises(ValueError):
                read(sample)
        for limit in (-1, False, 2**63):
            with self.assertRaises(ValueError):
                read(block(0), budget=limit)

    def test_mixed_markers_and_new_groups(self):
        sample = START + LOOP + block(0) + LOOP.replace(b"2011", b"2012") + block(1)
        self.assertEqual(len(read(sample)["training_windows"]), 2)
        self.assertEqual(
            read(LOOP + block(0), budget=0)["training_windows"][0]["merged_stream_lru"][
                "skips"
            ],
            1,
        )

    def test_cli_rejects_without_echo_and_matches_function(self):
        command = [
            sys.executable,
            "-I",
            "-S",
            "-B",
            audit.__file__,
            "--symbols",
            "2",
            "--features",
            "8",
            "--workers",
            "2",
        ]
        for log in (LOOP + block(1), b"do-not-echo\n" + block(1, n=17)):
            process = subprocess.run(
                command, input=log, capture_output=True, timeout=10
            )
            if log.startswith(LOOP):
                self.assertEqual(process.returncode, 0)
                self.assertEqual(json.loads(process.stdout), read(log))
            else:
                self.assertEqual(process.returncode, 2)
                self.assertFalse(process.stdout)
                self.assertNotIn(b"do-not-echo", process.stderr)
