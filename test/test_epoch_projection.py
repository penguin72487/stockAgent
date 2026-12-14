"""Synthetic checks. No trainer or site packages."""

import subprocess
import sys
import unittest

from scripts import analyze_epoch_projection as audit


def synthetic(*, fold=12, start=1, end=6, rank_start=4, pending=False):
    values, curves = [], []
    for e in range(start, end + 1 + pending):
        curves.append(
            dict(
                epoch=e,
                timing_rank_count=2,
                timing_synchronized=0,
                train_batches=2,
                train_optimizer_steps=1,
                train_total_s=10,
                train_total_s_max_rank=12,
                epoch_wall_s_max_rank=14,
                epoch_total_s=15,
                epoch_max_rank_s=16,
                train_max_rank_s=12,
                val_eval_s=1,
                val_metrics_s=1,
                test_curve_s=3,
                epoch_parallel_eval_overlap_s=2,
                train_model_forward_ms_per_batch=1000.0,
                train_loss_ms_per_batch=500.0,
                train_loss_cuda_ms_per_batch=0.0,
            )
        )
        if e <= end:
            # Opposite maxima. The writer can exceed the earlier MAX timestamp.
            pair = [
                dict(
                    rank=r,
                    epoch=e,
                    epoch_wall_s=(20 + e if r == 0 else 18),
                    train_total_s=10 + 2 * r,
                    model_forward_s=2.0,
                    loss_s=1.0,
                    grad_s=0.2,
                    fetch_s=0.02,
                    transfer_s=0.01,
                    batch_prepare_s=0.1,
                    step_s=0.1,
                    batches=2 + r,
                    optimizer_steps=1,
                )
                for r in (0, 1)
            ]
            values.append([e, 20 + e, 12] + ([pair] if e >= rank_start else []))
    return dict(
        timing=dict(
            fold=fold,
            current=end + 1,
            present=True,
            values=values,
            count=len(values),
            sha256="a" * 64,
        ),
        curve=dict(values=curves, count=len(curves), sha256="b" * 64),
    )


def native(doc):
    vals = doc["timing"]["values"]
    for i, (epoch, wall, train, *ranks) in enumerate(vals):
        vals[i] = dict(
            epoch=epoch,
            schema_version=1,
            timing_rank_count=2,
            complete_epoch_wall_s_max_rank=wall,
            complete_train_total_s_max_rank=train,
        )
        if ranks:
            vals[i]["rank_timing_v1"] = ranks[0]
    return doc


def first(doc):
    return audit.analyze(doc)["folds"][0]


class Accepted(unittest.TestCase):
    def test_host_regions_are_individual_intervals_not_additive(self):
        d = synthetic(start=4, end=4)
        row = d["curve"]["values"][0]
        row.update(train_fetch_ms_per_batch=5000, train_loss_cuda_ms_per_batch=9000)
        pair = d["timing"]["values"][0][3]
        pair[0].update(fetch_s=10)
        pair[1].update(fetch_s=12 + 1e-13, loss_s=12, transfer_s=12)
        a = audit.analyze(d)
        self.assertEqual(a["schema_version"], 2)
        self.assertTrue(a["limits"]["individual_train_region_bounds"])
        self.assertEqual(
            a["limits"]["bounded_host_region_names"], sorted(audit.REGIONS.values())
        )
        self.assertFalse(a["limits"]["subtraction_and_stage_shares"])
        self.assertEqual(
            a["folds"][0]["curve"]["cuda_positive_intervals_s"]["loss_cuda"]["mean"], 18
        )

    def test_old_window_does_not_claim_recent_coverage(self):
        d = synthetic(end=12)
        d["timing"]["current"] = 99999
        a = first(d)
        self.assertEqual(a["coverage"]["unconfirmed_after_last_complete"], 99987)
        self.assertEqual(a["recent"]["n"], 10)
        self.assertFalse(a["coverage"]["complete_recent_window"])
        del d["timing"]["current"]
        self.assertFalse(first(d)["coverage"]["complete_recent_window"])
        d["timing"]["current"] = 12
        self.assertTrue(first(d)["coverage"]["complete_recent_window"])

    def test_no_pre_max_possible_when_writer_supplies_both_clocks(self):
        d = synthetic(start=4, end=4)
        row = d["curve"]["values"][0]
        for key in audit.PRE:
            del row[key]
        row["epoch_wall_s_max_rank"] = 15
        d["timing"]["values"][0][3][1]["epoch_wall_s"] = 13
        self.assertEqual(first(d)["coverage"]["explicit_pair_rows"], 1)

    def test_first_two_by_epoch_mixed_optional_and_pending(self):
        d = synthetic(pending=True)
        report = first(d)
        self.assertEqual(report, first(native(d)))
        coverage = report["coverage"]
        self.assertEqual(
            (
                coverage["steady_rows"],
                coverage["steady_max_only"],
                coverage["explicit_pair_rows"],
            ),
            (4, 1, 3),
        )
        self.assertEqual(coverage["pending_curve"], 7)
        self.assertEqual(coverage["warmup_excluded"], [1, 2])
        self.assertEqual(report["steady"]["complete_max_wall_s"]["p50"], 24.5)
        pair = report["paired_rank_timing"]
        self.assertEqual(pair["epoch_wall_s"]["rank0_longer"], 3)
        self.assertEqual(pair["train_total_s"]["rank1_longer"], 3)
        self.assertEqual(pair["rank1"]["batches"]["p50"], 3)
        curve = report["curve"]
        self.assertEqual(curve["writer_host_regions_s"]["loss"]["p50"], 1.0)
        self.assertEqual(curve["cuda_interval_status"], "unmeasured")
        self.assertIsNone(curve["cuda_positive_intervals_s"]["loss_cuda"])

    def test_only_complete_window_is_labeled(self):
        self.assertFalse(
            first(synthetic(end=11, pending=True))["coverage"]["complete_recent_window"]
        )
        self.assertTrue(first(synthetic(end=12))["coverage"]["complete_recent_window"])
        d = synthetic(end=15)
        d["timing"]["values"] = d["timing"]["values"][-9:]
        self.assertFalse(first(d)["coverage"]["complete_recent_window"])

    def test_ties_not_winners(self):
        d = synthetic(start=4, end=4)
        row = d["curve"]["values"][0]
        pair = d["timing"]["values"][0][3]
        pair[0]["train_total_s"] = row["train_total_s"] = 12
        pair[1]["epoch_wall_s"] = pair[0]["epoch_wall_s"]
        r = first(d)["paired_rank_timing"]
        for key in ("epoch_wall_s", "train_total_s"):
            self.assertEqual(r[key]["ties"], 1)
            self.assertEqual(r[key]["absolute_difference_s"]["p50"], 0.0)

    def test_omitted_warmup_or_truncated_suffix(self):
        a = first(synthetic(start=3))
        self.assertEqual(a["coverage"]["warmup_unavailable"], [1, 2])
        self.assertEqual(a["steady"]["first"], 3)
        d = synthetic(end=30)
        d["curve"]["values"] = d["curve"]["values"][2:]
        d["curve"]["count"] -= 2
        d["timing"]["values"] = d["timing"]["values"][4:]
        b = first(d)
        self.assertEqual(b["coverage"]["curve_prefix_only"], 2)
        self.assertEqual(b["coverage"]["workflow_not_provided"], 4)
        self.assertEqual(b["coverage"]["curve_not_provided"], 0)
        self.assertEqual(b["steady"]["first"], 5)
        self.assertEqual(b["recent"]["first"], 21)
        self.assertEqual(b["steady"]["complete_max_wall_s"]["p95_nearest"], 49)

    def test_multifold_legacy_no_steady_or_rank(self):
        d = synthetic(rank_start=100)
        for row in d["curve"]["values"]:
            for name in audit.PRE:
                del row[name]
        report = audit.analyze({"folds": [d, synthetic(fold=13, end=2)]})
        a, b = report["folds"]
        self.assertIsNone(a["paired_rank_timing"])
        self.assertEqual(a["steady"]["n"], 4)
        self.assertIsNone(b["steady"])
        self.assertIsNone(b["curve"])
        self.assertIsNone(b["recent"])
        self.assertEqual(b["coverage"]["unconfirmed_after_last_complete"], 1)
        self.assertFalse(report["limits"]["hardware_limit_established"])

    def test_selective_cuda_intervals(self):
        d = synthetic()
        for r in (d["curve"]["values"][0], d["curve"]["values"][-1]):
            r.update(timing_synchronized=1, train_loss_cuda_ms_per_batch=250.0)
        c = first(d)["curve"]
        self.assertEqual(c["synchronized_rows"], 1)
        self.assertEqual(c["cuda_interval_status"], "positive_samples_only")
        self.assertEqual(
            c["cuda_positive_intervals_s"]["loss_cuda"],
            dict(n=1, mean=0.5, p50=0.5, p95_nearest=0.5),
        )


class Rejected(unittest.TestCase):
    def test_rank_stage_cannot_be_longer_than_its_own_training(self):
        for i in (0, 1):
            for key in audit.REGIONS:
                d = synthetic(start=4, end=4)
                d["timing"]["values"][0][3][i][key + "_s"] = 999
                with self.subTest(rank=i, stage=key):
                    self.reject(d)

    def test_writer_stage_bound_includes_legacy_and_unpaired_tail(self):
        for name in audit.REGIONS.values():
            for pending in (False, True):
                d = synthetic(start=4, end=4, rank_start=10, pending=pending)
                row = d["curve"]["values"][-1]
                row["train_" + name + "_ms_per_batch"] = 5500.0
                with self.subTest(name=name, pending=pending):
                    self.reject(d)

    def test_no_pre_max_contradiction_with_later_rank_and_writer(self):
        d = synthetic(start=4, end=4)
        row = d["curve"]["values"][0]
        for name in audit.PRE:
            del row[name]
        row["epoch_wall_s_max_rank"] = 19
        self.reject(d)
        self.reject(native(d))

    def reject(self, d):
        with self.assertRaises(ValueError):
            audit.analyze(d)

    def test_projection_and_lengths(self):
        d = synthetic()
        for obj in (
            None,
            [],
            {},
            {"folds": [d, d]},
            {"folds": []},
            {"folds": [d] * (audit.MAX_FOLDS + 1)},
            dict(d, private_extra="x"),
        ):
            with self.subTest(case=type(obj).__name__):
                self.reject(obj)
        for key, bad in (
            ("count", 5),
            ("count", 7),
            ("count", True),
            ("present", False),
            ("sha256", "0" * 63),
            ("fold", False),
            ("current", 5),
            ("values", []),
            ("values", [[1, 1, 1]] * (audit.MAX_ROWS + 1)),
        ):
            with self.subTest(key=key):
                d = synthetic()
                d["timing"][key] = bad
                self.reject(d)
        for env, values in (
            (
                "timing",
                dict(count=5, values=[[e, 20 + e, 12] for e in range(1, 6)], current=5),
            ),
            ("curve", dict(current=8)),
            ("curve", dict(fold=13)),
        ):
            d = synthetic()
            d[env].update(values)
            self.reject(d)

    def test_sequence_and_ends(self):
        for k in ("timing", "curve"):
            for order in ([0, 1, 2, 2, 4, 5], [0, 1, 3, 2, 4, 5], [0, 1, 3, 4, 5]):
                d = synthetic()
                part = d[k]
                part.update(count=len(order), values=[part["values"][i] for i in order])
                self.reject(d)
        for a, b in (
            (synthetic(end=4), synthetic()),
            (synthetic(), synthetic(end=5)),
            (synthetic(start=5), synthetic()),
            (synthetic(end=5), synthetic(start=6, end=6)),
        ):
            a["curve"] = b["curve"]
            a["timing"]["current"] = 7
            self.reject(a)

    def test_curve_types_clocks_overlap_and_schema(self):
        for key, bad in (
            ("timing_synchronized", True),
            ("timing_rank_count", 1),
            ("train_batches", 2.0),
            ("train_total_s", 0),
            ("train_total_s", float("nan")),
            ("epoch_total_s", float("inf")),
            ("train_loss_ms_per_batch", -1),
            ("train_total_s_max_rank", "12"),
            ("train_max_rank_s", 13),
            ("epoch_max_rank_s", 27),
            ("epoch_parallel_eval_overlap_s", 3),
            ("unknown", 5),
        ):
            with self.subTest(key=key):
                d = synthetic()
                d["curve"]["values"][0][key] = bad
                self.reject(d)
        d = synthetic()
        d["curve"]["values"][-1].pop("train_loss_ms_per_batch")
        self.reject(d)

    def test_workflow_native_or_compact(self):
        for key, bad in (
            (audit.WALL, 14),
            (audit.TRAIN, 13),
            ("timing_rank_count", 1),
            ("schema_version", True),
            ("epoch", False),
            ("extra", 0),
        ):
            d = native(synthetic())
            d["timing"]["values"][0][key] = bad
            self.reject(d)
        for row in (
            [1, 21, 12, None],
            [1, 21, 12, []],
            [1, 21],
            [1, 21, 12, [], 0],
            [1, 21, 0],
            [1, 21, True],
        ):
            d = synthetic()
            d["timing"]["values"][0] = row
            self.reject(d)

    def test_rank_missing_duplicate_and_curve_conflict(self):
        for update in (
            lambda p: p.pop(),
            lambda p: p.reverse(),
            lambda p: p[1].update(rank=0),
            lambda p: p[0].update(epoch=3),
            lambda p: p[1].pop("grad_s"),
            lambda p: p[0].update(excess=0),
            lambda p: p[1].update(epoch_wall_s=15),
            lambda p: p[0].update(epoch_wall_s=25),
            lambda p: p[1].update(train_total_s=11),
            lambda p: p[0].update(train_total_s=9),
            lambda p: p[0].update(batches=3),
            lambda p: p[0].update(optimizer_steps=2),
            lambda p: p[0].update(model_forward_s=1),
            lambda p: p[1].update(loss_s=float("inf")),
            lambda p: p[1].update(rank=True),
        ):
            with self.subTest(line=update.__code__.co_firstlineno):
                d = synthetic()
                update(d["timing"]["values"][-1][3])
                self.reject(d)

    def test_cli_refuses_without_echo_or_partial(self):
        raw = audit.encode(synthetic())
        for bad in (
            b"not-json-private",
            b'{"x":1,"x":2}',
            b"\xff",
            raw[:-1],
            b" " * (audit.MAX_BYTES + 1),
            audit.encode({"folds": [synthetic(), {}]}),
        ):
            result = subprocess.run(
                [sys.executable, "-I", "-S", "-B", audit.__file__],
                input=bad,
                capture_output=True,
                check=False,
                timeout=10,
            )
            self.assertEqual(
                (result.returncode, result.stdout, result.stderr),
                (2, b"", b"Epoch projection rejected.\n"),
            )
        with self.assertRaises(ValueError):
            audit.loads(b'{"epoch":1,"epoch":1}')


if __name__ == "__main__":
    unittest.main(verbosity=2)
