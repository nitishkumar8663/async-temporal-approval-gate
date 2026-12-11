"""Shared fixtures for the approval gate tests: a fake clock, a fake
Telegram transport, and small workflows built on the reused P1 types.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from approval_gate._deps import import_dasm
from approval_gate.channels import EscalationRouter, MockSlackChannel, MockTeamsChannel
from approval_gate.runner import ApprovalGateRunner
from approval_gate.workflow import GatePolicy, GateSpec, GatedWorkflow

ESCALATE_TO = "Priya Sharma, Finance Director"


class FakeClock:
    def __init__(self, start: datetime | None = None):
        self.now_value = start or datetime(2026, 11, 24, 12, 0, 0, tzinfo=timezone.utc)

    def now(self) -> datetime:
        return self.now_value

    def advance(self, seconds: float):
        self.now_value = self.now_value + timedelta(seconds=seconds)


class FakeTelegramTransport:
    """Records sends; replays queued callback updates."""

    def __init__(self):
        self.sent: list[dict] = []
        self.updates: list[dict] = []
        self._next_id = 1

    def send_message(self, chat_id, text, reply_markup):
        self.sent.append({"chat_id": chat_id, "text": text,
                          "reply_markup": reply_markup})
        return {"message_id": len(self.sent)}

    def get_updates(self):
        return list(self.updates)

    def tap(self, verdict: str, request_id: str, username: str = "nitish"):
        self.updates.append({
            "update_id": self._next_id,
            "callback_query": {
                "data": f"hitl:{verdict}:{request_id}",
                "from": {"username": username},
            },
        })
        self._next_id += 1


def make_router(base: Path, clock=None, sleep_fn=None, ttl_seconds: int = 60,
                on_expiry: str = "escalate", workflow=None):
    """Build a runner over mock Slack (primary) and mock Teams (escalation)."""
    primary = MockSlackChannel(base / "mock-slack")
    escalation = MockTeamsChannel(base / "mock-teams")
    router = EscalationRouter(primary, escalation, ESCALATE_TO)
    if workflow is None:
        workflow = build_fast_workflow(ttl_seconds=ttl_seconds, on_expiry=on_expiry)
    runner = ApprovalGateRunner(workflow, base / "runs", router,
                                now_fn=clock.now if clock else None,
                                sleep_fn=sleep_fn)
    return runner, primary, escalation


def build_fast_workflow(ttl_seconds: int = 60, on_expiry: str = "escalate"):
    """PO workflow with instant steps, for unit tests."""
    from demo.po_pipeline import build_workflow

    return build_workflow(ttl_seconds=ttl_seconds, on_expiry=on_expiry,
                          slow_seconds=0)


def build_crash_workflow(slow_step: str, slow_seconds: float,
                         ttl_seconds: int = 300, on_expiry: str = "escalate"):
    """Workflow with one slow step, for SIGKILL tests.

    Steps: draft -> validate -> issue (GATED) -> record. The slow step
    sleeps in small chunks so a kill can land mid-step.
    """
    dasm = import_dasm()
    Step = dasm.Step

    def make_slow(name, result):
        def fn(ctx):
            deadline = time.monotonic() + slow_seconds
            while time.monotonic() < deadline:
                time.sleep(0.2)
            return result
        return fn

    def draft(ctx):
        if slow_step == "draft":
            return make_slow("draft", {"po": "PO-1"})(ctx)
        return {"po": "PO-1"}

    def validate(ctx):
        return {"valid": True}

    def issue(ctx):
        if slow_step == "issue":
            return make_slow("issue", {"issued": True})(ctx)
        return {"issued": True}

    def record(ctx):
        return {"record": "ok"}

    steps = [
        Step("draft_po", draft),
        Step("validate_po", validate, depends_on=("draft_po",)),
        Step("issue_po", issue, depends_on=("validate_po",)),
        Step("record_po", record, depends_on=("issue_po",)),
    ]
    gates = {
        "issue_po": GateSpec(
            action="Issue PO-1 for $50,000",
            risk="critical",
            details={"po_number": "PO-1", "amount_usd": 50000},
            policy=GatePolicy(ttl_seconds=ttl_seconds, on_expiry=on_expiry,
                              escalate_to=ESCALATE_TO, max_escalations=1),
        )
    }
    return GatedWorkflow("po-approval", steps, gates)
