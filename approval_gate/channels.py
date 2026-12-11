"""Human channels for the approval gate: mocks plus the real adapter.

The Telegram adapter is agentic P8's ``TelegramChannel``, reused
directly (see ``runner.py``): it takes a transport supplied at runtime
and performs no network I/O itself. The Slack and Teams legs are
MOCKS, exactly as in autonomous #4: file-based stand-ins that record
what would have been sent, so the routing and the escalation path can
be exercised with no workspace connected. Every file a mock channel
writes carries a mock marker, and the rendered text carries a MOCK
banner, so a mock can never be mistaken for a real delivery.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ._deps import import_hitl


def _hitl_approval():
    return import_hitl().approval


def _hitl_channels():
    return import_hitl().channels


def _hitl_errors():
    return import_hitl().errors


class MockChannel:
    """File-based mock channel. Base for the mock Slack and mock Teams legs.

    Layout under ``outbox_dir``::

        requests/<request_id>.json    # rendered request + request record
        decisions/<request_id>.json   # Decision, written by the human side
        decisions/<request_id>.consumed  # marker: already polled once

    ``decide()`` is what the approval UI, the CLI or a test calls to
    record a human's verdict.
    """

    channel_name = "mock"
    banner = "MOCK - no message leaves this box"

    def __init__(self, outbox_dir: str | Path):
        self.outbox_dir = Path(outbox_dir)
        self.requests_dir = self.outbox_dir / "requests"
        self.decisions_dir = self.outbox_dir / "decisions"
        self.requests_dir.mkdir(parents=True, exist_ok=True)
        self.decisions_dir.mkdir(parents=True, exist_ok=True)

    def send(self, request) -> None:
        approval = _hitl_approval()
        rendered = approval.render_request(request)
        payload = {
            "mock": True,
            "channel": self.channel_name,
            "banner": self.banner,
            "request": request.to_dict(),
            "rendered": {
                "text": f"[{self.banner} - {self.channel_name}]\n" + rendered["text"],
                "buttons": rendered["buttons"],
                "request_id": rendered["request_id"],
                "risk": rendered["risk"],
                "action": rendered["action"],
            },
        }
        (self.requests_dir / f"{request.id}.json").write_text(
            json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8"
        )

    def decide(self, request_id: str, decision: str, by: str,
               reason: str = ""):
        approval = _hitl_approval()
        errors = _hitl_errors()
        if not (self.requests_dir / f"{request_id}.json").exists():
            raise errors.UnknownRequestError(
                f"no approval request {request_id!r} in mock {self.channel_name} outbox"
            )
        dec = approval.Decision(
            request_id=request_id, decision=decision, by=by, reason=reason
        )
        (self.decisions_dir / f"{request_id}.json").write_text(
            json.dumps(dec.to_dict(), indent=2, sort_keys=True), encoding="utf-8"
        )
        return dec

    def poll_decisions(self) -> list:
        approval = _hitl_approval()
        errors = _hitl_errors()
        out = []
        for path in sorted(self.decisions_dir.glob("*.json")):
            if (self.decisions_dir / f"{path.stem}.consumed").exists():
                continue
            try:
                dec = approval.Decision.from_dict(
                    json.loads(path.read_text(encoding="utf-8"))
                )
            except (json.JSONDecodeError, KeyError, errors.InvalidDecisionError):
                continue
            out.append(dec)
            (self.decisions_dir / f"{path.stem}.consumed").write_text("consumed")
        return out

    def poll_decision(self, request_id: str):
        """Poll for one request's decision only, without touching others.

        A decision for another run must not be consumed when this run
        polls: the shared outbox holds decisions for every run, and
        consuming them all on one run's check silently drops the rest.
        Returns the Decision, or None when there is none (yet), the
        file is malformed, or it was already consumed.
        """
        approval = _hitl_approval()
        errors = _hitl_errors()
        path = self.decisions_dir / f"{request_id}.json"
        if (self.decisions_dir / f"{request_id}.consumed").exists():
            return None
        if not path.exists():
            return None
        try:
            dec = approval.Decision.from_dict(
                json.loads(path.read_text(encoding="utf-8"))
            )
        except (json.JSONDecodeError, KeyError, errors.InvalidDecisionError):
            return None
        (self.decisions_dir / f"{request_id}.consumed").write_text("consumed")
        return dec

    def pending_requests(self) -> list[dict[str, Any]]:
        reqs = []
        for path in sorted(self.requests_dir.glob("*.json")):
            reqs.append(json.loads(path.read_text(encoding="utf-8")))
        return reqs


class MockSlackChannel(MockChannel):
    """MOCK Slack leg. Records what would have been posted to Slack.

    No Slack workspace is connected and no Slack API is called. The
    outbox files are the whole delivery.
    """

    channel_name = "mock-slack"
    banner = "MOCK SLACK - no message leaves this box"


class MockTeamsChannel(MockChannel):
    """MOCK Teams leg. Records what would have been posted to Teams.

    No Teams workspace is connected and no Teams API is called. The
    outbox files are the whole delivery.
    """

    channel_name = "mock-teams"
    banner = "MOCK TEAMS - no message leaves this box"


class EscalationRouter:
    """Routes a gate request to the primary channel, and an escalation
    to a NAMED human on the escalation channel.

    The escalation approver is a named human (for example the finance
    director), not a queue. The escalated request carries
    ``escalated_to`` in its details, so every channel renders the name,
    and the trail records who the escalation went to.
    """

    def __init__(self, primary_channel, escalation_channel,
                 escalate_to: str):
        if not str(escalate_to).strip():
            raise ValueError("escalation needs a named human (escalate_to)")
        self.primary_channel = primary_channel
        self.escalation_channel = escalation_channel
        self.escalate_to = str(escalate_to)

    def send(self, request) -> None:
        self.primary_channel.send(request)

    def send_escalated(self, request) -> None:
        request.details["escalated_to"] = self.escalate_to
        self.escalation_channel.send(request)

    def poll_decisions(self) -> list:
        seen: dict[str, Any] = {}
        for channel in (self.primary_channel, self.escalation_channel):
            for dec in channel.poll_decisions():
                seen.setdefault(dec.request_id, dec)
        return list(seen.values())

    def poll_decision(self, request_id: str):
        """Poll for one request's decision across both channels.

        Mock channels answer per-request. Channels without that method
        (P8's inbox and Telegram adapters) fall back to polling all
        decisions and filtering, which consumes the others.
        """
        for channel in (self.primary_channel, self.escalation_channel):
            poll_one = getattr(channel, "poll_decision", None)
            if poll_one is not None:
                dec = poll_one(request_id)
                if dec is not None:
                    return dec
            else:
                for dec in channel.poll_decisions():
                    if dec.request_id == request_id:
                        return dec
        return None


def telegram_channel(transport, chat_id: str, bot_token: str | None = None):
    """Build P8's real Telegram adapter.

    ``transport`` and ``chat_id`` are supplied at runtime by the caller,
    never hardcoded and never read from this repo. The adapter itself
    performs no network I/O. Wiring it to a real bot is a separate,
    human-gated step.
    """
    channels = _hitl_channels()
    return channels.TelegramChannel(
        transport=transport, chat_id=chat_id, bot_token=bot_token
    )
