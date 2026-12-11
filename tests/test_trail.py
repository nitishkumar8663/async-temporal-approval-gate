"""T11, T12, T13: trail hash chain, tamper detection, single-file export."""

import json
import tempfile
import unittest
from pathlib import Path

from approval_gate.trail import AccountabilityTrail
from tests.helpers import FakeClock, make_router


class TestTrail(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.clock = FakeClock()

    def tearDown(self):
        self.tmp.cleanup()

    def _run_with_trail(self, run_id="tr1"):
        runner, primary, _esc = make_router(self.base, clock=self.clock)
        out = runner.run(run_id)
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check(run_id)
        self.assertEqual(out.status, "completed")
        return runner

    def test_chain_verifies_and_sequences_increase(self):
        # T11.
        runner = self._run_with_trail()
        ok, problems = runner.verify_trail("tr1")
        self.assertTrue(ok, problems)
        events = runner.trail_events("tr1")
        seqs = [e["seq"] for e in events]
        self.assertEqual(seqs, list(range(1, len(events) + 1)))
        self.assertEqual(events[0]["prev_hash"], "0" * 64)
        for prev, cur in zip(events, events[1:]):
            self.assertEqual(cur["prev_hash"], prev["hash"])
        kinds = [e["event"] for e in events]
        for expected in ("run_started", "step_succeeded", "gate_requested",
                         "gate_approved", "run_completed"):
            self.assertIn(expected, kinds)

    def test_altered_event_detected(self):
        # T12, alter.
        runner = self._run_with_trail()
        path = self.base / "runs" / "tr1" / "trail.jsonl"
        lines = path.read_text().splitlines()
        event = json.loads(lines[2])
        event["step"] = "tampered-step"
        lines[2] = json.dumps(event, sort_keys=True)
        path.write_text("\n".join(lines) + "\n")
        ok, problems = runner.verify_trail("tr1")
        self.assertFalse(ok)
        self.assertTrue(any("seq 3" in p for p in problems), problems)

    def test_deleted_event_detected(self):
        # T12, delete.
        runner = self._run_with_trail()
        path = self.base / "runs" / "tr1" / "trail.jsonl"
        lines = path.read_text().splitlines()
        del lines[2]
        path.write_text("\n".join(lines) + "\n")
        ok, problems = runner.verify_trail("tr1")
        self.assertFalse(ok)
        self.assertTrue(any("seq" in p for p in problems), problems)

    def test_export_is_a_single_file_with_all_events(self):
        # T13.
        runner = self._run_with_trail()
        out_path = self.base / "exports" / "tr1-trail.json"
        runner.export_trail("tr1", out_path)
        self.assertTrue(out_path.exists())
        payload = json.loads(out_path.read_text())
        events = runner.trail_events("tr1")
        self.assertEqual(payload["run_id"], "tr1")
        self.assertEqual(payload["event_count"], len(events))
        self.assertTrue(payload["chain_valid"])
        self.assertEqual(payload["events"], events)
        self.assertEqual(payload["verification_problems"], [])

    def test_reexport_produces_identical_events(self):
        runner = self._run_with_trail()
        first = self.base / "exports" / "a.json"
        second = self.base / "exports" / "b.json"
        runner.export_trail("tr1", first)
        runner.export_trail("tr1", second)
        a = json.loads(first.read_text())
        b = json.loads(second.read_text())
        self.assertEqual(a["events"], b["events"])

    def test_empty_trail_verifies(self):
        trail = AccountabilityTrail(self.base / "empty-run")
        ok, problems = trail.verify()
        self.assertTrue(ok)
        self.assertEqual(problems, [])
        self.assertEqual(trail.events(), [])


if __name__ == "__main__":
    unittest.main()
