"""T7, T8, T16: real SIGKILL crash and resume, in a subprocess."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from approval_gate.channels import EscalationRouter, MockSlackChannel, MockTeamsChannel
from approval_gate.runner import ApprovalGateRunner
from tests.helpers import ESCALATE_TO, build_crash_workflow

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class TestCrashResume(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _worker_env(self):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(PROJECT_ROOT)
        return env

    def _spawn(self, mode, run_id, slow_step, slow_seconds):
        return subprocess.Popen(
            [sys.executable, str(PROJECT_ROOT / "tests" / "_crash_target.py"),
             mode, str(self.base), run_id, slow_step, str(slow_seconds)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=self._worker_env())

    def _wait_for_step_running(self, run_id, step, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            path = self.base / "runs" / run_id / "checkpoint.json"
            if path.exists():
                try:
                    state = json.loads(path.read_text())
                except json.JSONDecodeError:
                    time.sleep(0.1)
                    continue
                if state["steps"][step]["status"] == "running":
                    return True
            time.sleep(0.1)
        return False

    def _kill_mid_step(self, proc, run_id, step):
        self.assertTrue(self._wait_for_step_running(run_id, step),
                        f"{step} never reached running state")
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        self.assertEqual(proc.returncode, -signal.SIGKILL)

    def _fresh_runner(self, slow_step):
        primary = MockSlackChannel(self.base / "mock-slack")
        escalation = MockTeamsChannel(self.base / "mock-teams")
        router = EscalationRouter(primary, escalation, ESCALATE_TO)
        workflow = build_crash_workflow(slow_step, 0)
        return ApprovalGateRunner(workflow, self.base / "runs", router), primary

    def test_crash_mid_step_sigkill_then_resume(self):
        # T7. Kill during issue_po (after approval), resume, complete.
        proc = self._spawn("run", "c1", "issue", 20)
        out, err = proc.communicate(timeout=30)
        self.assertEqual(out.strip(), "paused", err)
        runner, primary = self._fresh_runner("issue")
        state = json.loads((self.base / "runs" / "c1" / "checkpoint.json").read_text())
        primary.decide(state["pending_request_id"], "approve", by="nitish")
        proc = self._spawn("check", "c1", "issue", 20)
        self._kill_mid_step(proc, "c1", "issue_po")
        # T16: the checkpoint is never torn JSON after the kill.
        state = json.loads((self.base / "runs" / "c1" / "checkpoint.json").read_text())
        self.assertEqual(state["steps"]["issue_po"]["status"], "running")
        self.assertEqual(state["steps"]["draft_po"]["status"], "succeeded")
        out = runner.resume("c1")
        self.assertEqual(out.status, "completed")
        state = json.loads((self.base / "runs" / "c1" / "checkpoint.json").read_text())
        attempts = {n: s["attempts"] for n, s in state["steps"].items()}
        self.assertEqual(attempts["draft_po"], 1, "succeeded steps run once")
        self.assertEqual(attempts["validate_po"], 1)
        self.assertEqual(attempts["issue_po"], 2, "interrupted, then re-run")
        self.assertEqual(attempts["record_po"], 1)
        kinds = [e["event"] for e in runner.trail_events("c1")]
        self.assertIn("crash_detected", kinds)
        self.assertLess(kinds.index("crash_detected"), kinds.index("run_completed"))
        crashed = [e for e in runner.trail_events("c1")
                   if e["event"] == "crash_detected"]
        self.assertEqual(crashed[0]["step"], "issue_po")
        ok, problems = runner.verify_trail("c1")
        self.assertTrue(ok, problems)

    def test_crash_before_gate_resumes_into_gate(self):
        # T8. Kill during draft_po (pre-gate), resume, approve, complete.
        proc = self._spawn("run", "c2", "draft", 20)
        self._kill_mid_step(proc, "c2", "draft_po")
        runner, primary = self._fresh_runner("draft")
        out = runner.resume("c2")
        self.assertEqual(out.status, "paused")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("c2")
        self.assertEqual(out.status, "completed")
        state = json.loads((self.base / "runs" / "c2" / "checkpoint.json").read_text())
        attempts = {n: s["attempts"] for n, s in state["steps"].items()}
        self.assertEqual(attempts["draft_po"], 2, "interrupted, then re-run")
        self.assertEqual(attempts["validate_po"], 1)
        self.assertEqual(attempts["issue_po"], 1)
        kinds = [e["event"] for e in runner.trail_events("c2")]
        for first, second in (("run_started", "crash_detected"),
                              ("crash_detected", "gate_requested"),
                              ("gate_requested", "gate_approved"),
                              ("gate_approved", "run_completed")):
            self.assertLess(kinds.index(first), kinds.index(second),
                            f"{first} must precede {second}: {kinds}")

    def test_checkpoint_never_torn_after_kill(self):
        # T16, standalone: kill mid-step, the checkpoint must load cleanly.
        proc = self._spawn("run", "c3", "draft", 20)
        self._kill_mid_step(proc, "c3", "draft_po")
        path = self.base / "runs" / "c3" / "checkpoint.json"
        state = json.loads(path.read_text())
        self.assertEqual(state["run_id"], "c3")
        self.assertIn("steps", state)
        runner, _primary = self._fresh_runner("draft")
        out = runner.resume("c3")
        self.assertEqual(out.status, "paused")


if __name__ == "__main__":
    unittest.main()
