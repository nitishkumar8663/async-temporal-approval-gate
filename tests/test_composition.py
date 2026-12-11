"""T1, T2, T9, T10: approve, deny, retry with backoff, retry exhaustion."""

import json
import tempfile
import unittest
from pathlib import Path

from approval_gate.runner import ApprovalGateRunner
from approval_gate.workflow import GatePolicy, GateSpec, GatedWorkflow
from tests.helpers import FakeClock, build_fast_workflow, make_router


class TestComposition(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.clock = FakeClock()

    def tearDown(self):
        self.tmp.cleanup()

    def test_approve_path_completes_and_reuses_pregate_results(self):
        # T1. Pre-gate steps run once; the gated step runs only after approval.
        calls = {"draft_po": 0, "validate_po": 0, "issue_po": 0, "record_po": 0}
        from approval_gate._deps import import_dasm

        dasm = import_dasm()
        Step = dasm.Step

        def counting(name, result):
            def fn(ctx):
                calls[name] += 1
                return result
            return fn

        steps = [
            Step("draft_po", counting("draft_po", {"po": "PO-1"})),
            Step("validate_po", counting("validate_po", {"valid": True}),
                 depends_on=("draft_po",)),
            Step("issue_po", counting("issue_po", {"issued": True}),
                 depends_on=("validate_po",)),
            Step("record_po", counting("record_po", {"record": "ok"}),
                 depends_on=("issue_po",)),
        ]
        gates = {"issue_po": GateSpec(
            action="Issue PO-1", risk="critical", details={"amount_usd": 50000},
            policy=GatePolicy(ttl_seconds=60, escalate_to="Priya Sharma, Finance Director"))}
        workflow = GatedWorkflow("po-approval", steps, gates)
        runner, primary, _esc = make_router(self.base, clock=self.clock,
                                            workflow=workflow)
        out = runner.run("t1")
        self.assertEqual(out.status, "paused")
        self.assertEqual(calls["draft_po"], 1)
        self.assertEqual(calls["issue_po"], 0)
        primary.decide(out.pending_request_id, "approve", by="nitish",
                       reason="ok")
        out = runner.check("t1")
        self.assertEqual(out.status, "completed")
        self.assertEqual(calls["draft_po"], 1, "pre-gate steps must not re-run")
        self.assertEqual(calls["validate_po"], 1)
        self.assertEqual(calls["issue_po"], 1)
        self.assertEqual(calls["record_po"], 1)
        kinds = [e["event"] for e in runner.trail_events("t1")]
        self.assertLess(kinds.index("gate_requested"), kinds.index("gate_approved"))
        self.assertLess(kinds.index("gate_approved"), kinds.index("run_completed"))

    def test_deny_path_stops_before_gated_step(self):
        # T2.
        runner, primary, _esc = make_router(self.base, clock=self.clock)
        out = runner.run("t2")
        self.assertEqual(out.status, "paused")
        primary.decide(out.pending_request_id, "deny", by="nitish",
                       reason="over budget")
        out = runner.check("t2")
        self.assertEqual(out.status, "denied")
        self.assertIn("over budget", out.note)
        state = json.loads((self.base / "runs" / "t2" / "checkpoint.json").read_text())
        self.assertEqual(state["steps"]["issue_po"]["status"], "pending")
        self.assertEqual(state["steps"]["record_po"]["status"], "pending")
        self.assertEqual(state["denied_reason"], "over budget")
        kinds = [e["event"] for e in runner.trail_events("t2")]
        self.assertIn("gate_denied", kinds)
        self.assertIn("run_stopped", kinds)

    def test_retry_with_backoff_then_success(self):
        # T9. The demo validate step fails on attempt 1, succeeds on 2.
        delays = []
        runner, _primary, _esc = make_router(
            self.base, clock=self.clock, sleep_fn=delays.append)
        out = runner.run("t9")
        self.assertEqual(out.status, "paused")
        self.assertEqual(delays, [0.1], "P1 backoff: base 0.1 * 2^0")
        state = json.loads((self.base / "runs" / "t9" / "checkpoint.json").read_text())
        self.assertEqual(state["steps"]["validate_po"]["attempts"], 2)
        kinds = [e["event"] for e in runner.trail_events("t9")
                 if e.get("step") == "validate_po"]
        self.assertLess(kinds.index("step_failed"), kinds.index("step_retried"))
        self.assertLess(kinds.index("step_retried"), kinds.index("step_succeeded"))

    def test_retry_exhaustion_fails_run(self):
        # T10.
        from approval_gate._deps import import_dasm

        dasm = import_dasm()
        Step = dasm.Step

        def always_fail(ctx):
            raise RuntimeError("vendor lookup down")

        steps = [
            Step("draft_po", lambda ctx: {"po": "PO-1"}),
            Step("validate_po", always_fail, depends_on=("draft_po",),
                 max_attempts=2, base_delay=0.0),
            Step("record_po", lambda ctx: {"record": "ok"},
                 depends_on=("validate_po",)),
        ]
        workflow = GatedWorkflow("po-approval", steps, {})
        runner, _p, _e = make_router(self.base, clock=self.clock,
                                     workflow=workflow, sleep_fn=lambda s: None)
        out = runner.run("t10")
        self.assertEqual(out.status, "failed")
        state = json.loads((self.base / "runs" / "t10" / "checkpoint.json").read_text())
        self.assertEqual(state["steps"]["validate_po"]["attempts"], 2)
        self.assertEqual(state["steps"]["record_po"]["status"], "pending")
        kinds = [e["event"] for e in runner.trail_events("t10")]
        self.assertIn("run_failed", kinds)

    def test_state_survives_a_fresh_runner_instance(self):
        runner, primary, _esc = make_router(self.base, clock=self.clock)
        out = runner.run("t1b")
        self.assertEqual(out.status, "paused")
        fresh = ApprovalGateRunner(
            build_fast_workflow(), self.base / "runs", runner.router,
            now_fn=self.clock.now, sleep_fn=lambda s: None)
        self.assertEqual(fresh.status("t1b")["status"], "paused")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = fresh.check("t1b")
        self.assertEqual(out.status, "completed")

    def test_second_check_after_completion_is_a_noop(self):
        runner, primary, _esc = make_router(self.base, clock=self.clock)
        out = runner.run("t1c")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("t1c")
        self.assertEqual(out.status, "completed")
        out = runner.check("t1c")
        self.assertEqual(out.status, "completed")
        self.assertEqual(out.note, "already final")

    def test_unknown_run_raises(self):
        from approval_gate.errors import UnknownRunError

        runner, _p, _e = make_router(self.base, clock=self.clock)
        with self.assertRaises(UnknownRunError):
            runner.status("no-such-run")

    def test_duplicate_run_id_refused(self):
        runner, _p, _e = make_router(self.base, clock=self.clock)
        runner.run("dup")
        with self.assertRaises(ValueError):
            runner.run("dup")


if __name__ == "__main__":
    unittest.main()
