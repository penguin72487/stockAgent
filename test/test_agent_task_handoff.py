"""Only private synthetic receipts, no production discovery or process queries."""

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from scripts import agent_task_handoff as h
from scripts import agent_workflow as wf

STAMP = "2026-01-02T03:04:05+00:00"
ROOT = Path(__file__).resolve().parents[1]
PRIVATE = "NOT-FOR-DISPLAY"
NEXT = "接手第一個有界工作"


def proof(n: int):
    return dict(
        path=str(ROOT / "artifacts" / PRIVATE / f"{n}.json"),
        size_bytes=33,
        mtime_ns=1,
        sha256=f"{n:064x}",
    )


def synthetic(task_id="demo"):
    return dict(
        schema_version=1,
        task_id=task_id,
        repo_root=str(ROOT),
        host=socket.gethostname(),
        state="active",
        objective=PRIVATE,
        updated_at_utc=STAMP,
        next_action=NEXT,
        selected_config=PRIVATE,
        history=[],
        evidence=[],
    )


class TaskHandoffTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.state = Path(temporary.name).resolve()
        self.workflow = wf.Workflow(ROOT, self.state)
        self.path = self.workflow.task_path("demo")
        self.card = self.path.with_name(h.CARD)
        self.task = synthetic()
        with wf.lock(self.path.with_suffix(".lock")):
            self.save()

    def save(self):
        wf.save(self.path, self.task)

    def read(self, **kwargs):
        return h.handoff(self.workflow, "demo", **kwargs)

    def cli(self, *flags, ok=True):
        cmd = [
            sys.executable,
            "-BIS",
            str(ROOT / "scripts/agent_workflow.py"),
            "--state-dir",
            str(self.state),
            "task",
            "handoff",
            "demo",
            *flags,
        ]
        result = subprocess.run(cmd, capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 0 if ok else 1, result.stderr.decode())
        self.assertNotIn(PRIVATE.encode(), result.stdout + result.stderr)
        if ok:
            return json.loads(result.stdout)
        self.assertFalse(result.stdout)

    def test_cli_private_by_default_and_opt_in_exact_next(self):
        self.cli(ok=False)
        self.assertFalse(self.card.exists())
        original = self.path.read_bytes()
        built = self.cli("--refresh")
        self.assertTrue(built["rebuilt"])
        self.assertEqual(built["task_sha256"], h._sha(original))
        self.assertEqual(built["milestone"], 0)
        self.assertNotIn("next_action", built)
        self.assertEqual(self.card.stat().st_mode & 0o777, 0o600)
        for token in (NEXT, PRIVATE, str(self.state), str(ROOT)):
            self.assertNotIn(token, json.dumps(built, ensure_ascii=False))
            self.assertNotIn(token, str(json.loads(self.card.read_bytes())))
        self.assertEqual(self.cli("--include-next")["next_action"], NEXT)
        self.assertFalse(self.cli("--refresh")["rebuilt"])
        self.assertEqual(self.path.read_bytes(), original)

    def test_read_counts_and_update_without_runs_or_evidence_io(self):
        evidence = self.state / "one"
        evidence.write_text("private fixture")
        item = proof(5)
        with mock.patch.object(wf, "file_evidence", return_value=item):
            self.workflow.update_task("demo", next_action="recent", evidence=[evidence])
        with (
            mock.patch.object(wf.Workflow, "runs", side_effect=AssertionError),
            mock.patch.object(wf, "file_evidence", side_effect=AssertionError),
            mock.patch.object(h, "_read", wraps=h._read) as reads,
        ):
            self.read(refresh=True)
            self.assertEqual(
                [call.args[2] for call in reads.call_args_list], [h.MAX_TASK]
            )
            reads.reset_mock()
            self.read()
            self.assertEqual(
                [call.args[2] for call in reads.call_args_list], [h.MAX_CARD]
            )
            reads.reset_mock()
            self.assertFalse(self.read(refresh=True)["rebuilt"])
            self.assertEqual(
                [call.args[2] for call in reads.call_args_list],
                [h.MAX_CARD, h.MAX_TASK],
            )
            reads.reset_mock()
            self.read(include_next=True)
            self.assertEqual(
                [call.args[2] for call in reads.call_args_list],
                [h.MAX_CARD, h.MAX_TASK],
            )

    def test_latest_only_is_bounded_including_resolution(self):
        self.task.update(evidence=[proof(i) for i in range(17)])
        self.task["history"] = [
            dict(
                at_utc=STAMP,
                next_action="old",
                state="paused",
                note=PRIVATE,
                evidence=[proof(0)],
            ),
            dict(
                at_utc=STAMP,
                next_action=NEXT,
                state="active",
                note=PRIVATE,
                evidence=self.task["evidence"][1:],
            ),
        ]
        self.save()
        result = self.read(refresh=True, include_next=True)
        self.assertEqual(result["evidence_count"], 16)
        self.assertEqual(result["next_action"], NEXT)
        self.assertEqual(
            [row["sha256"] for row in result["evidence"]],
            [f"{n:064x}" for n in range(9, 17)],
        )
        self.assertNotIn(PRIVATE, json.dumps(result))
        self.task["history"].append(
            dict(
                at_utc=STAMP,
                state="active",
                next_action=NEXT,
                note=PRIVATE,
                run_resolution=dict(evidence=[proof(21)], note=PRIVATE),
            )
        )
        self.save()
        with self.assertRaises(ValueError):
            self.read()
        newer = self.read(refresh=True)
        self.assertEqual(
            (newer["milestone"], newer["kind"], newer["evidence_count"]),
            (3, "resolution", 1),
        )
        self.assertEqual(newer["evidence"][0]["sha256"], proof(21)["sha256"])

    def test_stale_generation_replaced_same_size_and_mtime(self):
        a = self.read(refresh=True)
        old = self.path.stat()
        self.task["next_action"] = NEXT.replace("一", "二")
        self.save()
        os.utime(self.path, ns=(old.st_atime_ns, old.st_mtime_ns))
        self.assertEqual(self.path.stat().st_size, old.st_size)
        with self.assertRaises(ValueError):
            self.read()
        b = self.read(refresh=True, include_next=True)
        self.assertNotEqual(a["task_sha256"], b["task_sha256"])
        self.assertEqual(b["next_action"], self.task["next_action"])

    def test_bad_card_rebuild_and_private_proof_check(self):
        self.read(refresh=True)
        for invalid in (b"{", b"0" * (h.MAX_CARD + 1), b'{"body":{},"body":{}}'):
            self.card.write_bytes(invalid)
            with self.assertRaises(ValueError):
                self.read()
            self.assertTrue(self.read(refresh=True)["rebuilt"])
        data = json.loads(self.card.read_bytes())
        data["body"]["task_sha256"] = "e" * 64
        data["sha256"] = h._sha(h._encode(data["body"]))
        self.card.write_bytes(h._encode(data))
        with self.assertRaises(ValueError):
            self.read(include_next=True)
        self.assertTrue(self.read(refresh=True, include_next=True)["rebuilt"])
        data["body"]["injected"] = PRIVATE
        data["sha256"] = h._sha(h._encode(data["body"]))
        self.card.write_bytes(h._encode(data))
        with self.assertRaises(ValueError):
            self.read()

    def test_refresh_reprojects_a_well_formed_but_inaccurate_summary(self):
        initial = self.read(refresh=True)
        envelope = json.loads(self.card.read_bytes())
        envelope["body"]["milestone"] += 1
        envelope["sha256"] = h._sha(h._encode(envelope["body"]))
        self.card.write_bytes(h._encode(envelope))
        result = self.read(refresh=True)
        self.assertTrue(result["rebuilt"])
        self.assertEqual(result["milestone"], initial["milestone"])
        self.assertFalse(self.read(refresh=True)["rebuilt"])

    def test_local_only_inconsistent_milestone_and_wrong_input(self):
        for field in (
            dict(host="different-host"),
            dict(repo_root=str(self.state)),
            dict(task_id="other"),
            dict(schema_version=True),
            dict(state=PRIVATE),
            dict(next_action=" "),
            dict(
                history=[
                    dict(at_utc=STAMP, next_action="old", state="active", evidence=[])
                ]
            ),
            dict(evidence=[dict(proof(5), path="/outside/task.json")]),
            dict(evidence=[dict(proof(5), path=str(ROOT / ".." / "elsewhere"))]),
            dict(evidence=[dict(proof(5), size_bytes=True)]),
        ):
            self.task = {**synthetic(), **field}
            self.save()
            with self.subTest(fields=list(field)), self.assertRaises(ValueError):
                self.read(refresh=True)
        self.assertFalse(self.card.exists())

    def test_concurrent_change_and_writer_lock(self):
        with wf.lock(self.path.with_suffix(".lock")):
            with self.assertRaises(ValueError):
                self.read(refresh=True)
        project = h._project

        def swap(*args):
            result = project(*args)
            self.save()
            return result

        with (
            mock.patch.object(h, "_project", side_effect=swap),
            self.assertRaises(ValueError),
        ):
            self.read(refresh=True)
        self.assertFalse(self.card.exists())
        self.read(refresh=True)
        load = h._load

        def switch(*args):
            result = load(*args)
            self.save()
            return result

        with (
            mock.patch.object(h, "_load", side_effect=switch),
            self.assertRaises(ValueError),
        ):
            self.read()

    def test_redirected_card_source_and_lock_rejected(self):
        self.read(refresh=True)
        for path in (self.card, self.path, self.path.with_suffix(".lock")):
            other = path.with_suffix(".keep")
            path.rename(other)
            original = other.read_bytes()
            for kind in ("fifo", "hardlink", "symlink"):
                if kind == "fifo":
                    os.mkfifo(path, mode=0o600)
                elif kind == "hardlink":
                    os.link(other, path)
                else:
                    path.symlink_to(other)
                with self.assertRaises((ValueError, OSError)):
                    self.read(refresh=True)
                path.unlink()
                self.assertEqual(other.read_bytes(), original)
            other.rename(path)
        self.path.chmod(0o644)
        with self.assertRaises(ValueError):
            self.read(refresh=True)

    def test_no_completion_authority_and_no_runner_dispatch(self):
        self.read(refresh=True)
        with (
            mock.patch.object(wf, "file_evidence", return_value=proof(6)),
            mock.patch.object(
                wf.Workflow,
                "runs",
                return_value=[dict(name="test", run_id="r", state="failed")],
            ),
            self.assertRaisesRegex(ValueError, "latest run"),
        ):
            self.workflow.update_task("demo", state="complete", evidence=[self.path])
        self.assertEqual(self.workflow.read(self.path)["state"], "active")
        self.assertFalse(self.read()["runs_checked"])

    def test_oversized_next_fails_only_for_private_request(self):
        self.task["next_action"] = "x" * (h.MAX_NEXT + 1)
        self.save()
        self.read(refresh=True)
        with self.assertRaises(ValueError):
            self.read(include_next=True)

    def test_card_cannot_move_between_task_host_or_checkout(self):
        self.read(refresh=True)
        with mock.patch.object(socket, "gethostname", return_value="another-host"):
            with self.assertRaises(ValueError):
                self.read()
            with self.assertRaises(ValueError):
                self.read(refresh=True)
        foreign = wf.Workflow(ROOT.parent, self.state)
        with self.assertRaises(ValueError):
            h.handoff(foreign, "demo")
        moved = self.path.parent.with_name("moved")
        self.path.parent.rename(moved)
        with self.assertRaises(ValueError):
            h.handoff(self.workflow, "moved")
        self.path.parent.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.read(refresh=True)

    def test_failed_refresh_preserves_last_card_but_refuses_stale_view(self):
        self.read(refresh=True)
        old = self.card.read_bytes()
        self.save()
        with (
            mock.patch.object(h, "atomic_write_bytes", side_effect=OSError(PRIVATE)),
            self.assertRaises(ValueError),
        ):
            self.read(refresh=True)
        self.assertEqual(self.card.read_bytes(), old)
        with self.assertRaises(ValueError):
            self.read()
        self.assertTrue(self.read(refresh=True)["rebuilt"])
