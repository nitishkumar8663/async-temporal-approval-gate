"""The composed runner: P1 durability plus a P8 gate plus the trail.

Composition, step by step:

- Durable engine: agentic P1. The workflow is a P1 DAG; state is a P1
  checkpoint (atomic write after every change); step retries use P1's
  exponential-backoff delays. A run that is SIGKILLed mid-step resumes
  from the checkpoint in a fresh process: succeeded steps are skipped,
  the interrupted step is re-executed, and the trail records the crash.
- Approval gate: agentic P8. The ask is a P8 ``ApprovalRequest`` with
  P8 rendering (including secret redaction); decisions are P8
  ``Decision`` objects polled from the channel.
- Accountability trail: autonomous #6's append-only event log, with a
  SHA-256 hash chain added. Every step, approval, expiry, escalation,
  crash and resume is recorded in order.
- Timeout and escalation: NEW here. On expiry the gate escalates to a
  NAMED human on the escalation channel (one escalation per gate step),
  and a second expiry denies. The gate never hangs.

The clock (``now_fn``) and the sleep function (``sleep_fn``) are
injectable so expiry and backoff are deterministic in tests.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from ._deps import import_dasm, import_hitl
from .channels import EscalationRouter
from .errors import UnknownRunError
from .trail import AccountabilityTrail, utc_now


@dataclass
class RunOutcome:
    run_id: str
    status: str  # completed | paused | denied | failed
    workflow: str
    run_dir: Path
    steps: dict = field(default_factory=dict)
    pending_request_id: str | None = None
    note: str = ""


class ApprovalGateRunner:
    def __init__(self, workflow, runs_dir: str | Path,
                 router: EscalationRouter,
                 now_fn: Callable[[], datetime] | None = None,
                 sleep_fn: Callable[[float], None] | None = None):
        self.workflow = workflow
        self.runs_dir = Path(runs_dir)
        self.router = router
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self.sleep_fn = sleep_fn or time.sleep
        dasm = import_dasm()
        self._store_cls = dasm.CheckpointStore
        self._new_state = dasm.new_state
        hitl = import_hitl()
        self._ApprovalRequest = hitl.ApprovalRequest

    # -- public API ----------------------------------------------------
    def run(self, run_id: str | None = None) -> RunOutcome:
        run_id = run_id or uuid.uuid4().hex[:12]
        store = self._store_cls(self.runs_dir / run_id)
        if store.exists():
            raise ValueError(f"run {run_id!r} already exists; use check() or resume()")
        trail = AccountabilityTrail(store.run_dir)
        state = self._new_state(run_id, self.workflow.name,
                                [s.name for s in self.workflow.steps])
        state["status"] = "running"
        state["pending_request_id"] = None
        state["pending_request"] = None
        state["decisions"] = {}
        state["escalations"] = {}
        store.save(state)
        trail.append("run_started", run_id=run_id, workflow=self.workflow.name)
        return self._execute(store, trail, state)

    def check(self, run_id: str) -> RunOutcome:
        """Poll the channels once and advance a paused (or running) run."""
        store, trail, state = self._load(run_id)
        if state["status"] in ("completed", "denied", "failed"):
            return RunOutcome(run_id, state["status"], state["workflow"],
                              store.run_dir, state["steps"], note="already final")
        if state["status"] != "paused":
            return self._execute(store, trail, state)
        return self._advance_paused(store, trail, state)

    def resume(self, run_id: str) -> RunOutcome:
        """Resume a run after a crash, in a fresh process.

        Steps left "running" were interrupted mid-flight: the trail
        records a crash_detected event for each, and they are
        re-executed from scratch. Succeeded steps are never re-run.
        """
        store, trail, state = self._load(run_id)
        if state["status"] in ("completed", "denied", "failed"):
            return RunOutcome(run_id, state["status"], state["workflow"],
                              store.run_dir, state["steps"], note="already final")
        crashed = [name for name, s in state["steps"].items()
                   if s["status"] == "running"]
        for name in crashed:
            trail.append("crash_detected", run_id=run_id, step=name,
                         attempts=state["steps"][name]["attempts"])
            state["steps"][name]["status"] = "pending"
            state["steps"][name]["error"] = "interrupted by crash; re-executed on resume"
        if crashed:
            state["status"] = "running"
            store.save(state)
            trail.append("run_resumed", run_id=run_id, workflow=state["workflow"],
                         crashed_steps=crashed)
        if state["status"] == "paused":
            return self._advance_paused(store, trail, state)
        return self._execute(store, trail, state)

    def status(self, run_id: str) -> dict:
        store, _trail, state = self._load(run_id)
        return {
            "run_id": run_id,
            "workflow": state["workflow"],
            "status": state["status"],
            "steps": {n: s["status"] for n, s in state["steps"].items()},
            "pending_request_id": state.get("pending_request_id"),
            "denied_reason": state.get("denied_reason"),
        }

    def trail_events(self, run_id: str) -> list[dict]:
        store = self._store_cls(self.runs_dir / run_id)
        if not store.exists():
            raise UnknownRunError(f"no such run: {run_id!r}")
        return AccountabilityTrail(store.run_dir).events()

    def verify_trail(self, run_id: str) -> tuple[bool, list[str]]:
        store = self._store_cls(self.runs_dir / run_id)
        if not store.exists():
            raise UnknownRunError(f"no such run: {run_id!r}")
        return AccountabilityTrail(store.run_dir).verify()

    def export_trail(self, run_id: str, path: str | Path) -> Path:
        store = self._store_cls(self.runs_dir / run_id)
        if not store.exists():
            raise UnknownRunError(f"no such run: {run_id!r}")
        state = store.load()
        return AccountabilityTrail(store.run_dir).export(
            path, run_id=run_id, workflow=state["workflow"])

    # -- helpers -------------------------------------------------------
    def _load(self, run_id: str):
        store = self._store_cls(self.runs_dir / run_id)
        try:
            state = store.load()
        except Exception as exc:  # noqa: BLE001 - missing/corrupt both mean no run
            raise UnknownRunError(f"no such run: {run_id!r} ({exc})") from exc
        return store, AccountabilityTrail(store.run_dir), state

    # -- execution -----------------------------------------------------
    def _execute(self, store, trail, state) -> RunOutcome:
        results = {n: s["result"] for n, s in state["steps"].items()
                   if s["status"] == "succeeded"}
        for step in self.workflow.order():
            st = state["steps"][step.name]
            if st["status"] == "succeeded":
                continue
            if step.name in self.workflow.gates and not self._gate_approved(state, step.name):
                return self._pause_at_gate(store, trail, state, step)
            outcome = self._run_step_with_retries(store, trail, state, step, results)
            if outcome is not None:
                return outcome
            results[step.name] = state["steps"][step.name]["result"]
        state["status"] = "completed"
        state["pending_request_id"] = None
        store.save(state)
        trail.append("run_completed", run_id=state["run_id"])
        return RunOutcome(state["run_id"], "completed", state["workflow"],
                          store.run_dir, state["steps"])

    def _run_step_with_retries(self, store, trail, state, step, results):
        """Run one step with P1 backoff retries. Returns an outcome on
        exhaustion, else None (step succeeded)."""
        st = state["steps"][step.name]
        while True:
            st["status"] = "running"
            st["attempts"] += 1
            st["started_at"] = utc_now()
            store.save(state)
            trail.append("step_started", run_id=state["run_id"], step=step.name,
                         attempt=st["attempts"])
            try:
                result = step.fn({"results": dict(results),
                                  "run_dir": store.run_dir,
                                  "step": step.name,
                                  "attempt": st["attempts"]})
            except Exception as exc:  # noqa: BLE001 - step failure is a retryable event
                st["error"] = str(exc)
                trail.append("step_failed", run_id=state["run_id"], step=step.name,
                             attempt=st["attempts"], error=str(exc))
                if st["attempts"] >= step.max_attempts:
                    st["status"] = "failed"
                    state["status"] = "failed"
                    store.save(state)
                    trail.append("run_failed", run_id=state["run_id"],
                                 failed_step=step.name, error=str(exc))
                    return RunOutcome(state["run_id"], "failed", state["workflow"],
                                      store.run_dir, state["steps"],
                                      note=f"step {step.name} failed after "
                                           f"{st['attempts']} attempts: {exc}")
                delay = step.backoff_delay(st["attempts"])
                trail.append("step_retried", run_id=state["run_id"], step=step.name,
                             attempt=st["attempts"], delay_seconds=delay)
                st["status"] = "pending"
                store.save(state)
                self.sleep_fn(delay)
                continue
            st["status"] = "succeeded"
            st["result"] = result
            st["error"] = None
            state["status"] = "running"
            store.save(state)
            trail.append("step_succeeded", run_id=state["run_id"], step=step.name,
                         attempt=st["attempts"])
            return None

    def _gate_approved(self, state: dict, step_name: str) -> bool:
        return any(
            d.get("decision") == "approve" and d.get("step") == step_name
            for d in state.get("decisions", {}).values()
        )

    def _pause_at_gate(self, store, trail, state, step) -> RunOutcome:
        gate = self.workflow.gates[step.name]
        req = self._ApprovalRequest.create(
            workflow=self.workflow.name, run_id=state["run_id"],
            step=step.name, action=gate.action, risk=gate.risk,
            details=dict(gate.details), ttl_seconds=gate.policy.ttl_seconds,
            now=self.now_fn(),
        )
        state["status"] = "paused"
        state["pending_request_id"] = req.id
        state["pending_request"] = req.to_dict()
        store.save(state)  # full state serialised BEFORE the request goes out
        self.router.send(req)
        trail.append("gate_requested", run_id=state["run_id"], step=step.name,
                     request_id=req.id, action=gate.action, risk=gate.risk,
                     expires_at=req.expires_at)
        trail.append("run_paused", run_id=state["run_id"], step=step.name,
                     request_id=req.id)
        return RunOutcome(state["run_id"], "paused", state["workflow"],
                          store.run_dir, state["steps"],
                          pending_request_id=req.id,
                          note=f"paused at gate on step {step.name!r}; "
                               f"approval request {req.id}")

    # -- advancing a paused run ----------------------------------------
    def _advance_paused(self, store, trail, state) -> RunOutcome:
        req_id = state.get("pending_request_id")
        step_name = self._step_for_request(state, req_id)
        dec = self.router.poll_decision(req_id)
        if dec is not None:
            return self._apply_decision(store, trail, state, req_id,
                                        dec, step_name)
        req = None
        pending = state.get("pending_request")
        if pending:
            req = self._ApprovalRequest.from_dict(pending)
        if req is not None and req.is_expired(self.now_fn()):
            return self._apply_expiry(store, trail, state, req, step_name)
        return RunOutcome(state["run_id"], "paused", state["workflow"],
                          store.run_dir, state["steps"],
                          pending_request_id=req_id,
                          note="no decision yet; still paused")

    def _apply_decision(self, store, trail, state, req_id, dec, step_name) -> RunOutcome:
        state["decisions"][req_id] = {**dec.to_dict(), "step": step_name}
        if dec.decision == "deny":
            state["status"] = "denied"
            state["pending_request_id"] = None
            state["pending_request"] = None
            state["denied_reason"] = dec.reason or f"denied by {dec.by}"
            store.save(state)
            trail.append("gate_denied", run_id=state["run_id"], step=step_name,
                         request_id=req_id, by=dec.by, reason=dec.reason)
            trail.append("run_stopped", run_id=state["run_id"], step=step_name,
                         reason=state["denied_reason"])
            return RunOutcome(state["run_id"], "denied", state["workflow"],
                              store.run_dir, state["steps"],
                              note=f"denied by {dec.by}: {dec.reason or 'no reason given'}")
        state["status"] = "running"
        state["pending_request_id"] = None
        state["pending_request"] = None
        store.save(state)
        trail.append("gate_approved", run_id=state["run_id"], step=step_name,
                     request_id=req_id, by=dec.by, reason=dec.reason)
        trail.append("gate_resumed", run_id=state["run_id"], step=step_name,
                     request_id=req_id)
        return self._execute(store, trail, state)

    def _apply_expiry(self, store, trail, state, req, step_name) -> RunOutcome:
        gate = self.workflow.gates[step_name]
        policy = gate.policy
        used = state.get("escalations", {}).get(step_name, 0)
        trail.append("gate_expired", run_id=state["run_id"], step=step_name,
                     request_id=req.id, policy=policy.on_expiry)
        if policy.on_expiry == "deny" or used >= policy.max_escalations:
            state["status"] = "denied"
            state["pending_request_id"] = None
            state["pending_request"] = None
            state["denied_reason"] = f"approval request {req.id} expired with no decision"
            store.save(state)
            trail.append("gate_denied", run_id=state["run_id"], step=step_name,
                         request_id=req.id, by="system", reason="expired")
            trail.append("run_stopped", run_id=state["run_id"], step=step_name,
                         reason=state["denied_reason"])
            return RunOutcome(state["run_id"], "denied", state["workflow"],
                              store.run_dir, state["steps"],
                              note="expired with no decision; denied per policy")
        # Escalate: one follow-up request to the NAMED human, fresh TTL.
        state.setdefault("escalations", {})[step_name] = used + 1
        follow_up = self._ApprovalRequest.create(
            workflow=self.workflow.name, run_id=state["run_id"],
            step=step_name, action=gate.action, risk=gate.risk,
            details=dict(gate.details), ttl_seconds=policy.ttl_seconds,
            escalated=True, now=self.now_fn(),
        )
        state["pending_request_id"] = follow_up.id
        state["pending_request"] = follow_up.to_dict()
        store.save(state)
        self.router.send_escalated(follow_up)
        trail.append("gate_escalated", run_id=state["run_id"], step=step_name,
                     request_id=follow_up.id, supersedes=req.id,
                     escalated_to=policy.escalate_to)
        trail.append("gate_requested", run_id=state["run_id"], step=step_name,
                     request_id=follow_up.id, action=gate.action,
                     risk=gate.risk, expires_at=follow_up.expires_at,
                     escalated=True, escalated_to=policy.escalate_to)
        return RunOutcome(state["run_id"], "paused", state["workflow"],
                          store.run_dir, state["steps"],
                          pending_request_id=follow_up.id,
                          note=f"expired; escalated to {policy.escalate_to} "
                               f"as {follow_up.id}")

    # -- helpers --------------------------------------------------------
    def _step_for_request(self, state: dict, req_id) -> str:
        for step in self.workflow.steps:
            if step.name in self.workflow.gates and state["steps"][step.name]["status"] != "succeeded":
                return step.name
        raise UnknownRunError(f"no gated step awaiting request {req_id!r}")
