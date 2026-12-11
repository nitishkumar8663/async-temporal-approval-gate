"""Workflow definition: a P1 DAG with a P8 gate inside it.

The workflow is a purchase order (PO) pipeline. Steps are agentic
P1 ``Step`` objects in a P1 ``Workflow`` (DAG, topological order,
retry policy per step). A gated step carries a ``GateSpec``: the human
ask plus the timeout and escalation policy. The gate itself is not a
step that runs code; it is a pause point the runner enforces before
the gated step executes.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from ._deps import import_dasm


@dataclass
class GatePolicy:
    """Timeout and escalation for one gate.

    ``ttl_seconds`` is the decision window. ``on_expiry`` is "escalate"
    or "deny". On escalate, one follow-up request goes to
    ``escalate_to``, a NAMED human, on the escalation channel, with a
    fresh TTL. A second expiry denies the run. ``max_escalations``
    defaults to 1, so the gate can never hang: at most two TTL windows
    elapse before a final state.
    """

    ttl_seconds: int = 900
    on_expiry: str = "escalate"
    escalate_to: str = ""
    max_escalations: int = 1

    def __post_init__(self):
        if self.ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if self.on_expiry not in ("escalate", "deny"):
            raise ValueError("on_expiry must be 'escalate' or 'deny'")
        if self.on_expiry == "escalate" and not self.escalate_to.strip():
            raise ValueError("escalate policy needs a named human (escalate_to)")
        if self.max_escalations < 0:
            raise ValueError("max_escalations must be >= 0")


@dataclass
class GateSpec:
    """The human ask for one gated step, plus its policy."""

    action: str
    risk: str
    details: dict = field(default_factory=dict)
    policy: GatePolicy = field(default_factory=GatePolicy)


class GatedWorkflow:
    """A P1 Workflow plus a gate spec per gated step name."""

    def __init__(self, name: str, steps: list, gates: dict[str, GateSpec]):
        dasm = import_dasm()
        self.name = name
        self.workflow = dasm.Workflow(name, steps)
        self.gates = dict(gates)
        for step_name in self.gates:
            if step_name not in {s.name for s in steps}:
                raise ValueError(f"gate declared for unknown step {step_name!r}")

    def __getitem__(self, name: str):
        return self.workflow[name]

    @property
    def steps(self):
        return self.workflow.steps

    def order(self):
        return self.workflow.order()
