"""T3, T4, T5, T6: timeout, escalation to a named human, second expiry."""

import json
import tempfile
import unittest
from pathlib import Path

from approval_gate.workflow import GatePolicy
from tests.helpers import ESCALATE_TO, FakeClock, make_router


class TestGateTimeoutEscalation(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.clock = FakeClock()

    def tearDown(self):
        self.tmp.cleanup()

    def _paused_run(self, run_id="g1", ttl_seconds=60, on_expiry="escalate"):
        runner, primary, escalation = make_router(
            self.base, clock=self.clock, ttl_seconds=ttl_seconds,
            on_expiry=on_expiry)
        out = runner.run(run_id)
        self.assertEqual(out.status, "paused")
        return runner, primary, escalation, out

    def test_timeout_escalates_to_named_human(self):
        # T3.
        runner, primary, escalation, out = self._paused_run()
        first_req = out.pending_request_id
        self.assertEqual(len(primary.pending_requests()), 1)
        self.assertEqual(len(escalation.pending_requests()), 0)
        self.clock.advance(61)
        out = runner.check("g1")
        self.assertEqual(out.status, "paused")
        self.assertNotEqual(out.pending_request_id, first_req)
        follow = json.loads(
            (self.base / "mock-teams" / "requests"
             / f"{out.pending_request_id}.json").read_text())
        self.assertTrue(follow["mock"])
        self.assertEqual(follow["request"]["details"]["escalated_to"], ESCALATE_TO)
        self.assertIn(ESCALATE_TO, follow["rendered"]["text"])
        self.assertTrue(follow["request"]["escalated"])
        kinds = [e["event"] for e in runner.trail_events("g1")]
        self.assertLess(kinds.index("gate_expired"), kinds.index("gate_escalated"))
        esc = [e for e in runner.trail_events("g1") if e["event"] == "gate_escalated"][0]
        self.assertEqual(esc["escalated_to"], ESCALATE_TO)
        self.assertEqual(esc["supersedes"], first_req)

    def test_escalated_approval_completes_run(self):
        # T4.
        runner, _primary, escalation, out = self._paused_run()
        self.clock.advance(61)
        out = runner.check("g1")
        escalation.decide(out.pending_request_id, "approve",
                          by="Priya Sharma", reason="approved on escalation")
        out = runner.check("g1")
        self.assertEqual(out.status, "completed")
        approved = [e for e in runner.trail_events("g1")
                    if e["event"] == "gate_approved"]
        self.assertEqual(len(approved), 1)
        self.assertEqual(approved[0]["by"], "Priya Sharma")

    def test_second_expiry_denies_and_never_hangs(self):
        # T5. Two TTL windows, then a final state.
        runner, _primary, _esc, out = self._paused_run()
        self.clock.advance(61)
        out = runner.check("g1")
        self.assertEqual(out.status, "paused")
        self.clock.advance(61)
        out = runner.check("g1")
        self.assertEqual(out.status, "denied")
        self.assertIn("expired", out.note)
        out = runner.check("g1")
        self.assertEqual(out.status, "denied")
        self.assertEqual(out.note, "already final")
        state = json.loads((self.base / "runs" / "g1" / "checkpoint.json").read_text())
        self.assertEqual(state["steps"]["issue_po"]["status"], "pending")

    def test_late_decision_does_not_revive_denied_run(self):
        # T6.
        runner, primary, escalation, out = self._paused_run()
        first_req = out.pending_request_id
        self.clock.advance(61)
        out = runner.check("g1")
        second_req = out.pending_request_id
        self.clock.advance(61)
        out = runner.check("g1")
        self.assertEqual(out.status, "denied")
        primary.decide(first_req, "approve", by="nitish", reason="too late")
        escalation.decide(second_req, "approve", by="Priya Sharma", reason="too late")
        out = runner.check("g1")
        self.assertEqual(out.status, "denied")
        state = json.loads((self.base / "runs" / "g1" / "checkpoint.json").read_text())
        self.assertEqual(state["steps"]["issue_po"]["status"], "pending")

    def test_expiry_with_deny_policy_denies_at_once(self):
        runner, primary, _esc, out = self._paused_run(
            run_id="g2", on_expiry="deny")
        self.clock.advance(61)
        out = runner.check("g2")
        self.assertEqual(out.status, "denied")
        self.assertEqual(len(primary.pending_requests()), 1, "no follow-up request")

    def test_no_expiry_before_ttl(self):
        runner, _p, _e, out = self._paused_run()
        self.clock.advance(59)
        out = runner.check("g1")
        self.assertEqual(out.status, "paused")
        self.assertEqual(out.note, "no decision yet; still paused")

    def test_decision_before_expiry_wins(self):
        runner, primary, _e, out = self._paused_run()
        self.clock.advance(30)
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("g1")
        self.assertEqual(out.status, "completed")

    def test_escalate_policy_needs_a_named_human(self):
        with self.assertRaises(ValueError):
            GatePolicy(ttl_seconds=60, on_expiry="escalate", escalate_to="")

    def test_first_request_goes_to_primary_not_escalation(self):
        runner, primary, escalation, out = self._paused_run()
        self.assertEqual(len(primary.pending_requests()), 1)
        self.assertEqual(len(escalation.pending_requests()), 0)
        req = primary.pending_requests()[0]["request"]
        self.assertNotIn("escalated_to", req["details"])


if __name__ == "__main__":
    unittest.main()
