"""Async temporal approval gate: durable PO workflow with a human gate.

Composition of three existing Spark projects, not a new engine:

- agentic P1 durable agent state machine: DAG workflows, atomic
  checkpointing, crash recovery, exponential-backoff retries.
- agentic P8 async HITL gate: approval requests, decisions, the local
  inbox channel and the Telegram adapter.
- autonomous #6 deterministic rollback engine: the append-only event
  log the accountability trail is built on.

New here: the composition itself, timeout plus escalation to a named
human, the hash-chained accountability trail with single-file export,
and the mock Slack and mock Teams channels.

There is no Temporal.io here. The durable engine is agentic P1.
"""

from .channels import (
    EscalationRouter,
    MockSlackChannel,
    MockTeamsChannel,
    telegram_channel,
)
from .errors import (
    ApprovalGateError,
    TrailVerifyError,
    UnknownRequestError,
    UnknownRunError,
)
from .runner import ApprovalGateRunner, RunOutcome
from .trail import AccountabilityTrail
from .workflow import GatePolicy, GateSpec, GatedWorkflow

__version__ = "0.1.0"

__all__ = [
    "ApprovalGateRunner",
    "RunOutcome",
    "GatedWorkflow",
    "GateSpec",
    "GatePolicy",
    "EscalationRouter",
    "MockSlackChannel",
    "MockTeamsChannel",
    "telegram_channel",
    "AccountabilityTrail",
    "ApprovalGateError",
    "TrailVerifyError",
    "UnknownRequestError",
    "UnknownRunError",
]
