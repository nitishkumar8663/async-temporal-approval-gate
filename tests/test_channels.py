"""T14, T15: mock channels labelled, no network imports, Telegram adapter."""

import json
import re
import tempfile
import unittest
from pathlib import Path

from approval_gate.channels import (
    MockSlackChannel,
    MockTeamsChannel,
    telegram_channel,
)
from tests.helpers import FakeClock, FakeTelegramTransport, make_router


class TestChannels(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.clock = FakeClock()

    def tearDown(self):
        self.tmp.cleanup()

    def _request_id(self):
        runner, _p, _e = make_router(self.base, clock=self.clock)
        out = runner.run("ch1")
        self.assertEqual(out.status, "paused")
        return runner, out.pending_request_id

    def test_mock_slack_files_carry_mock_marker_and_banner(self):
        # T14, Slack leg.
        _runner, req_id = self._request_id()
        payload = json.loads(
            (self.base / "mock-slack" / "requests" / f"{req_id}.json").read_text())
        self.assertTrue(payload["mock"])
        self.assertEqual(payload["channel"], "mock-slack")
        self.assertIn("MOCK SLACK", payload["rendered"]["text"])
        self.assertIn("no message leaves this box", payload["rendered"]["text"])

    def test_mock_teams_files_carry_mock_marker_and_banner(self):
        # T14, Teams leg: force an escalation so Teams receives a request.
        runner, _p, _e = make_router(self.base, clock=self.clock)
        out = runner.run("ch2")
        self.clock.advance(61)
        out = runner.check("ch2")
        payload = json.loads(
            (self.base / "mock-teams" / "requests" / f"{out.pending_request_id}.json").read_text())
        self.assertTrue(payload["mock"])
        self.assertEqual(payload["channel"], "mock-teams")
        self.assertIn("MOCK TEAMS", payload["rendered"]["text"])

    def test_mock_channels_round_trip_decisions(self):
        slack = MockSlackChannel(self.base / "mock-slack")
        teams = MockTeamsChannel(self.base / "mock-teams")
        _runner, req_id = self._request_id()
        dec = slack.decide(req_id, "deny", by="nitish", reason="no")
        self.assertEqual(dec.decision, "deny")
        self.assertEqual([d.request_id for d in slack.poll_decisions()], [req_id])
        self.assertEqual(slack.poll_decisions(), [], "each decision polled once")
        with self.assertRaises(Exception):
            teams.decide("no-such-request", "approve", by="nitish")

    def test_no_network_imports_in_package(self):
        # T14: nothing in approval_gate may touch the network.
        package = Path(__file__).resolve().parents[1] / "approval_gate"
        banned = re.compile(
            r"^\s*(import\s+(socket|http\.client|urllib|requests)|"
            r"from\s+(socket|http\.client|urllib|requests)\b)", re.MULTILINE)
        for path in sorted(package.glob("*.py")):
            text = path.read_text()
            self.assertIsNone(banned.search(text), f"network import in {path.name}")

    def test_telegram_adapter_sends_and_reads_callbacks(self):
        # T15. P8's real TelegramChannel against a fake transport.
        from approval_gate._deps import import_hitl

        hitl = import_hitl()
        transport = FakeTelegramTransport()
        channel = telegram_channel(transport, chat_id="12345")
        req = hitl.ApprovalRequest.create(
            workflow="po-approval", run_id="tg1", step="issue_po",
            action="Issue PO-1", risk="critical",
            details={"amount_usd": 50000}, ttl_seconds=60)
        channel.send(req)
        self.assertEqual(len(transport.sent), 1)
        sent = transport.sent[0]
        self.assertEqual(sent["chat_id"], "12345")
        self.assertIn("Issue PO-1", sent["text"])
        buttons = sent["reply_markup"]["inline_keyboard"][0]
        self.assertEqual({b["text"] for b in buttons}, {"✅ Approve", "❌ Deny"})
        transport.tap("approve", req.id)
        decisions = channel.poll_decisions()
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].request_id, req.id)
        self.assertEqual(decisions[0].decision, "approve")
        self.assertEqual(decisions[0].by, "nitish")
        transport.tap("deny", "apr-unknown")
        decisions = channel.poll_decisions()
        self.assertEqual(decisions[0].request_id, "apr-unknown")
        self.assertEqual(decisions[0].decision, "deny")

    def test_telegram_channel_needs_transport_and_chat(self):
        from approval_gate._deps import import_hitl

        hitl = import_hitl()
        with self.assertRaises(ValueError):
            hitl.TelegramChannel(transport=None, chat_id="123")
        with self.assertRaises(ValueError):
            hitl.TelegramChannel(transport=FakeTelegramTransport(), chat_id="  ")


if __name__ == "__main__":
    unittest.main()
