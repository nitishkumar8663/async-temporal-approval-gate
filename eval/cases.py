"""Frozen eval cases v2: Async Temporal Approval Gate.

100 cases: 70 dev (D01-D70) / 30 holdout (H01-H30). Each case is a
function that asserts one behaviour; a case passes only when every
check inside it passes. No case is weakened to make the numbers pass.

D01-D16 are the v1 eval cases (T1-T16), implemented as executable
checks against the real code. The rest extend the same surface:
gate timeout and escalation, composition and retry, the trail,
channels, crash and resume, the CLI, and the demo. H01-H30 are new
scenarios written for v2, never used to tune the code.

No model calls: this eval is pure local fixture code plus real
subprocess SIGKILL tests (D63-D66, H28) and the demo (D70). The
crash cases fail, never skip, when the worker cannot be spawned.
Each case runs in its own temp dir and cleans up after itself.

Run with: python3 eval/run_eval.py
"""

import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Bind the real demo package now, before any import_dasm()/import_hitl()
# call inserts a sibling project dir at the front of sys.path: P8's
# demo/ is a real package and would shadow this project's demo/.
import demo.po_pipeline  # noqa: F401

from approval_gate import (  # noqa: E402
    AccountabilityTrail,
    ApprovalGateRunner,
    EscalationRouter,
    GatePolicy,
    GateSpec,
    GatedWorkflow,
    MockSlackChannel,
    MockTeamsChannel,
    telegram_channel,
)
from approval_gate._deps import import_dasm, import_hitl  # noqa: E402
from approval_gate.errors import UnknownRunError  # noqa: E402
from tests.helpers import (  # noqa: E402
    ESCALATE_TO,
    FakeClock,
    FakeTelegramTransport,
    build_fast_workflow,
    make_router,
)

EVAL_DIR = os.path.dirname(os.path.abspath(__file__))


def check(condition, detail=""):
    if not condition:
        raise AssertionError(detail or "check failed")


@contextlib.contextmanager
def _base():
    tmp = tempfile.TemporaryDirectory()
    try:
        yield Path(tmp.name)
    finally:
        tmp.cleanup()


def _load_checkpoint(base, run_id):
    return json.loads(
        (base / "runs" / run_id / "checkpoint.json").read_text())


def _kinds(runner, run_id):
    return [e["event"] for e in runner.trail_events(run_id)]


def _paused(base, clock=None, run_id="r1", ttl_seconds=60, on_expiry="escalate",
            workflow=None, sleep_fn=None):
    """Run until paused at the gate. Returns (runner, primary, escalation, out)."""
    clock = clock or FakeClock()
    runner, primary, escalation = make_router(
        base, clock=clock, ttl_seconds=ttl_seconds, on_expiry=on_expiry,
        workflow=workflow, sleep_fn=sleep_fn)
    out = runner.run(run_id)
    check(out.status == "paused", f"expected paused, got {out.status}: {out.note}")
    return runner, primary, escalation, out


def _po_workflow(ttl_seconds=60, on_expiry="escalate", escalate_to=ESCALATE_TO,
                 max_escalations=1, gated=("issue_po",), flaky_failures=0,
                 slow_step=None, slow_seconds=0.0):
    """PO workflow with configurable gates, flaky validate, slow steps.

    Steps: draft -> validate -> issue -> record. Draft returns the PO
    record; validate reads the draft result and fails
    ``flaky_failures`` times before succeeding; issue returns the PO
    number it read from the draft result; record returns the PO number
    it read from the issue result. All figures synthetic.
    """
    dasm = import_dasm()
    Step = dasm.Step

    def draft(ctx):
        if slow_step == "draft_po":
            _sleep_chunks(slow_seconds)
        return {"po_number": "PO-2026-1042", "amount_usd": 50000,
                "vendor": "Acme Office Supplies Ltd"}

    def validate(ctx):
        if slow_step == "validate_po":
            _sleep_chunks(slow_seconds)
        if ctx["attempt"] <= flaky_failures:
            raise RuntimeError("vendor credit check timed out; retrying")
        check(ctx["results"]["draft_po"]["amount_usd"] == 50000,
              "validate must see the draft result")
        return {"valid": True, "line_total_usd": 50000}

    def issue(ctx):
        if slow_step == "issue_po":
            _sleep_chunks(slow_seconds)
        return {"issued": True,
                "po_number": ctx["results"]["draft_po"]["po_number"]}

    def record(ctx):
        if slow_step == "record_po":
            _sleep_chunks(slow_seconds)
        return {"record": "ok",
                "po_number": ctx["results"]["issue_po"]["po_number"]}

    steps = [
        Step("draft_po", draft),
        Step("validate_po", validate, depends_on=("draft_po",),
             max_attempts=3, base_delay=0.1, backoff_factor=2.0, max_delay=1.0),
        Step("issue_po", issue, depends_on=("validate_po",)),
        Step("record_po", record, depends_on=("issue_po",)),
    ]
    gates = {
        name: GateSpec(
            action="Issue PO-2026-1042 for $50,000",
            risk="critical",
            details={"po_number": "PO-2026-1042", "amount_usd": 50000},
            policy=GatePolicy(ttl_seconds=ttl_seconds, on_expiry=on_expiry,
                              escalate_to=escalate_to,
                              max_escalations=max_escalations),
        )
        for name in gated
    }
    return GatedWorkflow("po-approval", steps, gates)


def _sleep_chunks(seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        time.sleep(0.2)


def _router_for(base, escalate_to=ESCALATE_TO, primary="slack", escalation="teams"):
    def _channel(kind, subdir):
        if kind == "slack":
            return MockSlackChannel(base / subdir)
        return MockTeamsChannel(base / subdir)

    prim = _channel(primary, "mock-slack" if primary == "slack" else "mock-teams")
    esc = _channel(escalation, "mock-slack" if escalation == "slack" else "mock-teams")
    return EscalationRouter(prim, esc, escalate_to), prim, esc


def _runner_for(base, workflow, clock=None, sleep_fn=None, escalate_to=ESCALATE_TO,
                primary="slack", escalation="teams"):
    router, prim, esc = _router_for(base, escalate_to, primary, escalation)
    runner = ApprovalGateRunner(workflow, base / "runs", router,
                                now_fn=clock.now if clock else None,
                                sleep_fn=sleep_fn)
    return runner, prim, esc


# ---------------------------------------------------------------------------
# Crash worker: a self-contained script written to the temp dir, so the
# SIGKILL cases can kill a slow step that is not draft/issue (the
# shipped tests/_crash_target.py only slows those two).
# ---------------------------------------------------------------------------

_CRASH_WORKER = '''\
import sys
from pathlib import Path

sys.path.insert(0, __PROJECT_ROOT__)
sys.path.insert(0, __EVAL_DIR__)

from approval_gate.runner import ApprovalGateRunner
from cases import _po_workflow, _router_for

def main():
    mode, base_dir, run_id, slow_step, slow_seconds = sys.argv[1:6]
    slow_step = {"draft": "draft_po", "validate": "validate_po",
                 "issue": "issue_po", "record": "record_po"}[slow_step]
    base = Path(base_dir)
    router, _prim, _esc = _router_for(base)
    workflow = _po_workflow(slow_step=slow_step, slow_seconds=float(slow_seconds),
                            ttl_seconds=300)
    runner = ApprovalGateRunner(workflow, base / "runs", router)
    if mode == "run":
        print(runner.run(run_id).status, flush=True)
    elif mode == "check":
        print(runner.check(run_id).status, flush=True)
    elif mode == "resume":
        print(runner.resume(run_id).status, flush=True)
    else:
        raise ValueError(f"unknown mode {mode!r}")

if __name__ == "__main__":
    main()
'''


def _write_crash_worker(base):
    path = base / "_crash_worker.py"
    text = _CRASH_WORKER.replace("__PROJECT_ROOT__", repr(PROJECT_ROOT))
    text = text.replace("__EVAL_DIR__", repr(EVAL_DIR))
    path.write_text(text, encoding="utf-8")
    return path


def _spawn_worker(worker, mode, base, run_id, slow_step, slow_seconds):
    env = dict(os.environ)
    env["PYTHONPATH"] = PROJECT_ROOT
    return subprocess.Popen(
        [sys.executable, str(worker), mode, str(base), run_id,
         slow_step, str(slow_seconds)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)


def _wait_for_step_running(base, run_id, step, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        path = base / "runs" / run_id / "checkpoint.json"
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


def _kill_mid_step(proc, base, run_id, step):
    check(_wait_for_step_running(base, run_id, step),
          f"{step} never reached running state")
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    check(proc.returncode == -signal.SIGKILL,
          f"worker exit {proc.returncode}, expected SIGKILL")


def _spawn_shipped_crash_target(mode, base, run_id, slow_step, slow_seconds):
    """Spawn tests/_crash_target.py (draft/issue slow steps only)."""
    env = dict(os.environ)
    env["PYTHONPATH"] = PROJECT_ROOT
    return subprocess.Popen(
        [sys.executable, str(Path(PROJECT_ROOT) / "tests" / "_crash_target.py"),
         mode, str(base), run_id, slow_step, str(slow_seconds)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)


# ---------------------------------------------------------------------------
# Dev cases D01-D70
# ---------------------------------------------------------------------------

def D01():
    """T1: approve path completes, pre-gate steps run once."""
    with _base() as base:
        clock = FakeClock()
        calls = {"draft_po": 0, "validate_po": 0, "issue_po": 0, "record_po": 0}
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
            policy=GatePolicy(ttl_seconds=60,
                              escalate_to="Priya Sharma, Finance Director"))}
        workflow = GatedWorkflow("po-approval", steps, gates)
        runner, primary, _esc = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("t1")
        check(out.status == "paused", f"got {out.status}")
        check(calls["draft_po"] == 1 and calls["issue_po"] == 0,
              f"calls before approval: {calls}")
        primary.decide(out.pending_request_id, "approve", by="nitish", reason="ok")
        out = runner.check("t1")
        check(out.status == "completed", f"got {out.status}: {out.note}")
        check(calls == {"draft_po": 1, "validate_po": 1, "issue_po": 1,
                        "record_po": 1}, f"pre-gate steps re-ran: {calls}")
        kinds = _kinds(runner, "t1")
        check(kinds.index("gate_requested") < kinds.index("gate_approved")
              < kinds.index("run_completed"), f"trail order wrong: {kinds}")


def D02():
    """T2: deny path stops before the gated step."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _esc, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "deny", by="nitish",
                       reason="over budget")
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status}")
        check("over budget" in out.note, f"note: {out.note}")
        state = _load_checkpoint(base, "r1")
        check(state["steps"]["issue_po"]["status"] == "pending", "issue ran")
        check(state["steps"]["record_po"]["status"] == "pending", "record ran")
        check(state["denied_reason"] == "over budget", "reason not recorded")
        kinds = _kinds(runner, "r1")
        check("gate_denied" in kinds and "run_stopped" in kinds, f"{kinds}")


def D03():
    """T3: timeout escalates to a named human on the escalation channel."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, escalation, out = _paused(base, clock)
        first_req = out.pending_request_id
        check(len(primary.pending_requests()) == 1, "first request not on primary")
        check(len(escalation.pending_requests()) == 0, "escalation got a request early")
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status}")
        check(out.pending_request_id != first_req, "no new follow-up request")
        follow = json.loads(
            (base / "mock-teams" / "requests"
             / f"{out.pending_request_id}.json").read_text())
        check(follow["mock"] is True, "follow-up not marked mock")
        check(follow["request"]["details"]["escalated_to"] == ESCALATE_TO,
              "follow-up does not name the escalation approver")
        check(ESCALATE_TO in follow["rendered"]["text"], "name missing from text")
        check(follow["request"]["escalated"] is True, "follow-up not flagged escalated")
        kinds = _kinds(runner, "r1")
        check(kinds.index("gate_expired") < kinds.index("gate_escalated"), f"{kinds}")
        esc = [e for e in runner.trail_events("r1")
               if e["event"] == "gate_escalated"][0]
        check(esc["escalated_to"] == ESCALATE_TO, "trail names wrong human")
        check(esc["supersedes"] == first_req, "trail supersedes wrong request")


def D04():
    """T4: escalated approval completes the run."""
    with _base() as base:
        clock = FakeClock()
        runner, _primary, escalation, out = _paused(base, clock)
        clock.advance(61)
        out = runner.check("r1")
        escalation.decide(out.pending_request_id, "approve",
                          by="Priya Sharma", reason="approved on escalation")
        out = runner.check("r1")
        check(out.status == "completed", f"got {out.status}: {out.note}")
        approved = [e for e in runner.trail_events("r1")
                    if e["event"] == "gate_approved"]
        check(len(approved) == 1 and approved[0]["by"] == "Priya Sharma",
              f"gate_approved wrong: {approved}")


def D05():
    """T5: second expiry denies, no hang; later check is a no-op."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e, out = _paused(base, clock)
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status} after first expiry")
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status} after second expiry")
        check("expired" in out.note, f"note: {out.note}")
        out = runner.check("r1")
        check(out.status == "denied" and out.note == "already final",
              f"re-check not a no-op: {out.status} / {out.note}")
        state = _load_checkpoint(base, "r1")
        check(state["steps"]["issue_po"]["status"] == "pending", "issue ran")


def D06():
    """T6: late decision does not revive a denied run."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, escalation, out = _paused(base, clock)
        first_req = out.pending_request_id
        clock.advance(61)
        out = runner.check("r1")
        second_req = out.pending_request_id
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status}")
        primary.decide(first_req, "approve", by="nitish", reason="too late")
        escalation.decide(second_req, "approve", by="Priya Sharma", reason="too late")
        out = runner.check("r1")
        check(out.status == "denied", f"late decision revived the run: {out.status}")
        state = _load_checkpoint(base, "r1")
        check(state["steps"]["issue_po"]["status"] == "pending", "issue ran")


def D07():
    """Expiry with deny policy denies at once, no follow-up request."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _esc, out = _paused(base, clock, run_id="g2",
                                             on_expiry="deny")
        clock.advance(61)
        out = runner.check("g2")
        check(out.status == "denied", f"got {out.status}")
        check(len(primary.pending_requests()) == 1, "a follow-up request appeared")


def D08():
    """No expiry before the TTL: 59s in, still paused, same request."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e, out = _paused(base, clock)
        first_req = out.pending_request_id
        clock.advance(59)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status}")
        check(out.pending_request_id == first_req, "request changed before expiry")
        check(out.note == "no decision yet; still paused", f"note: {out.note}")


def D09():
    """Decision before expiry wins: approve at 30s completes the run."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        clock.advance(30)
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("r1")
        check(out.status == "completed", f"got {out.status}: {out.note}")


def D10():
    """Escalate policy needs a named human; other GatePolicy values rejected."""
    for kwargs in (
        dict(ttl_seconds=60, on_expiry="escalate", escalate_to=""),
        dict(ttl_seconds=60, on_expiry="escalate", escalate_to="   "),
        dict(ttl_seconds=0, on_expiry="escalate", escalate_to=ESCALATE_TO),
        dict(ttl_seconds=-5, on_expiry="escalate", escalate_to=ESCALATE_TO),
        dict(ttl_seconds=60, on_expiry="ignore", escalate_to=ESCALATE_TO),
        dict(ttl_seconds=60, on_expiry="escalate", escalate_to=ESCALATE_TO,
             max_escalations=-1),
    ):
        try:
            GatePolicy(**kwargs)
        except ValueError:
            continue
        raise AssertionError(f"GatePolicy accepted invalid {kwargs}")
    GatePolicy(ttl_seconds=60, on_expiry="deny")
    GatePolicy(ttl_seconds=60, on_expiry="escalate", escalate_to=ESCALATE_TO,
               max_escalations=0)


def D11():
    """First request goes to the primary channel, never the escalation one."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, escalation, out = _paused(base, clock)
        check(len(primary.pending_requests()) == 1, "primary has no request")
        check(len(escalation.pending_requests()) == 0, "escalation got a request")
        req = primary.pending_requests()[0]["request"]
        check("escalated_to" not in req["details"], "first request names an escalatee")


def D12():
    """Expiry exactly at the TTL boundary: advance exactly 60s, gate expires."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e, out = _paused(base, clock)
        first_req = out.pending_request_id
        clock.advance(60)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status}")
        check(out.pending_request_id != first_req,
              "no escalation at the exact TTL boundary")


def D13():
    """A decision filed exactly at the TTL boundary still wins over expiry."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        clock.advance(60)
        primary.decide(out.pending_request_id, "approve", by="nitish",
                       reason="in time")
        out = runner.check("r1")
        check(out.status == "completed",
              f"decision at the boundary lost to expiry: {out.status}")


def D14():
    """max_escalations=0: first expiry denies immediately, no escalation."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(ttl_seconds=60, max_escalations=0)
        runner, primary, escalation, out = _paused(base, clock, workflow=workflow)
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status}")
        check(len(escalation.pending_requests()) == 0, "escalation happened anyway")
        state = _load_checkpoint(base, "r1")
        check(state.get("escalations", {}).get("issue_po", 0) == 0,
              "escalation counted")


def D15():
    """max_escalations=2: two escalations, then the third expiry denies."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(ttl_seconds=60, max_escalations=2)
        runner, _p, escalation, out = _paused(base, clock, workflow=workflow)
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status} after expiry 1")
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status} after expiry 2")
        state = _load_checkpoint(base, "r1")
        check(state["escalations"]["issue_po"] == 2, "escalation count wrong")
        check(len(escalation.pending_requests()) == 2, "two follow-ups expected")
        clock.advance(61)
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status} after expiry 3")


def D16():
    """Exactly one escalation per gate step: counts and channels prove it."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, escalation, out = _paused(base, clock)
        clock.advance(61)
        out = runner.check("r1")
        state = _load_checkpoint(base, "r1")
        check(state["escalations"]["issue_po"] == 1, "escalation count wrong")
        check(len(primary.pending_requests()) == 1, "primary request count wrong")
        check(len(escalation.pending_requests()) == 1, "escalation request count wrong")


def D17():
    """Follow-up request carries a fresh TTL and supersedes the first."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e, out = _paused(base, clock)
        first_req = out.pending_request_id
        clock.advance(61)
        out = runner.check("r1")
        follow = json.loads(
            (base / "mock-teams" / "requests"
             / f"{out.pending_request_id}.json").read_text())
        check(follow["request"]["escalated"] is True, "follow-up not flagged")
        expires = datetime.fromisoformat(
            follow["request"]["expires_at"].replace("Z", "+00:00"))
        expected = datetime(2026, 11, 24, 12, 2, 1, tzinfo=timezone.utc)
        check(expires == expected, f"fresh TTL wrong: {expires} != {expected}")
        esc = [e for e in runner.trail_events("r1")
               if e["event"] == "gate_escalated"][0]
        check(esc["supersedes"] == first_req, "supersedes wrong")
        check(esc["request_id"] == out.pending_request_id, "trail request id wrong")


def D18():
    """A decision on the superseded first request is ignored after escalation."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, escalation, out = _paused(base, clock)
        first_req = out.pending_request_id
        clock.advance(61)
        out = runner.check("r1")
        follow_id = out.pending_request_id
        primary.decide(first_req, "approve", by="nitish", reason="too late")
        out = runner.check("r1")
        check(out.status == "paused", f"superseded decision applied: {out.status}")
        check(out.pending_request_id == follow_id, "pending request changed")
        escalation.decide(follow_id, "approve", by="Priya Sharma")
        out = runner.check("r1")
        check(out.status == "completed", f"got {out.status}")


def D19():
    """Escalated deny: the named human denies the follow-up, run denied."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, escalation, out = _paused(base, clock)
        clock.advance(61)
        out = runner.check("r1")
        escalation.decide(out.pending_request_id, "deny", by="Priya Sharma",
                          reason="not this quarter")
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status}")
        check("not this quarter" in out.note, f"note: {out.note}")
        state = _load_checkpoint(base, "r1")
        check(state["steps"]["issue_po"]["status"] == "pending", "issue ran")
        check(state["denied_reason"] == "not this quarter", "reason not recorded")


def D20():
    """A bare GateSpec fails fast: the default policy escalates with no named human."""
    try:
        GateSpec(action="Issue PO-1", risk="critical")
    except ValueError:
        pass
    else:
        raise AssertionError("GateSpec with the default policy should fail fast")
    spec = GateSpec(action="Issue PO-1", risk="critical",
                    policy=GatePolicy(ttl_seconds=60, on_expiry="deny"))
    check(spec.policy.on_expiry == "deny", "deny policy not kept")
    check(spec.details == {}, "details should default to empty")


def D21():
    """T9: retry with backoff, then success; P1 formula delay 0.1s."""
    with _base() as base:
        clock = FakeClock()
        delays = []
        runner, _p, _e = make_router(base, clock=clock, sleep_fn=delays.append)
        out = runner.run("t9")
        check(out.status == "paused", f"got {out.status}")
        check(delays == [0.1], f"P1 backoff wrong: {delays}")
        state = _load_checkpoint(base, "t9")
        check(state["steps"]["validate_po"]["attempts"] == 2, "attempt count wrong")
        kinds = [e["event"] for e in runner.trail_events("t9")
                 if e.get("step") == "validate_po"]
        check(kinds.index("step_failed") < kinds.index("step_retried")
              < kinds.index("step_succeeded"), f"retry order wrong: {kinds}")


def D22():
    """T10: retry exhaustion fails the run; later steps never execute."""
    with _base() as base:
        clock = FakeClock()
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
        runner, _p, _e = make_router(base, clock=clock, workflow=workflow,
                                     sleep_fn=lambda s: None)
        out = runner.run("t10")
        check(out.status == "failed", f"got {out.status}")
        state = _load_checkpoint(base, "t10")
        check(state["steps"]["validate_po"]["attempts"] == 2, "attempt count wrong")
        check(state["steps"]["record_po"]["status"] == "pending", "record ran")
        kinds = _kinds(runner, "t10")
        check("run_failed" in kinds, f"no run_failed: {kinds}")
        failed = [e for e in runner.trail_events("t10")
                  if e["event"] == "run_failed"][0]
        check(failed["failed_step"] == "validate_po", "run_failed names wrong step")


def D23():
    """State survives a fresh runner instance; the fresh runner completes it."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _esc = make_router(base, clock=clock)
        out = runner.run("t1b")
        check(out.status == "paused", f"got {out.status}")
        fresh = ApprovalGateRunner(
            build_fast_workflow(), base / "runs", runner.router,
            now_fn=clock.now, sleep_fn=lambda s: None)
        check(fresh.status("t1b")["status"] == "paused", "fresh runner lost state")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = fresh.check("t1b")
        check(out.status == "completed", f"got {out.status}")


def D24():
    """Second check after completion is a no-op."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _esc = make_router(base, clock=clock)
        out = runner.run("t1c")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("t1c")
        check(out.status == "completed", f"got {out.status}")
        out = runner.check("t1c")
        check(out.status == "completed" and out.note == "already final",
              f"re-check not a no-op: {out.status} / {out.note}")


def D25():
    """Unknown run raises UnknownRunError on status, check, trail, export."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e = make_router(base, clock=clock)
        for fn in (lambda: runner.status("no-such-run"),
                   lambda: runner.check("no-such-run"),
                   lambda: runner.resume("no-such-run"),
                   lambda: runner.trail_events("no-such-run"),
                   lambda: runner.verify_trail("no-such-run"),
                   lambda: runner.export_trail("no-such-run", base / "x.json")):
            try:
                fn()
            except UnknownRunError:
                continue
            raise AssertionError("unknown run did not raise UnknownRunError")


def D26():
    """Duplicate run id refused."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e = make_router(base, clock=clock)
        runner.run("dup")
        try:
            runner.run("dup")
        except ValueError:
            return
        raise AssertionError("duplicate run id accepted")


def D27():
    """P1 backoff formula: base * factor^(attempt-1), capped at max_delay."""
    dasm = import_dasm()
    Step = dasm.Step
    step = Step("s", lambda ctx: None, max_attempts=5, base_delay=0.1,
                backoff_factor=2.0, max_delay=1.0)
    check(step.backoff_delay(1) == 0.1, "attempt 1 delay wrong")
    check(step.backoff_delay(2) == 0.2, "attempt 2 delay wrong")
    check(step.backoff_delay(3) == 0.4, "attempt 3 delay wrong")
    check(step.backoff_delay(4) == 0.8, "attempt 4 delay wrong")
    check(step.backoff_delay(5) == 1.0, "cap not applied at attempt 5")
    check(step.backoff_delay(9) == 1.0, "cap not applied at attempt 9")


def D28():
    """max_attempts=1: a failing step fails the run with no retry event."""
    with _base() as base:
        clock = FakeClock()
        dasm = import_dasm()
        Step = dasm.Step

        def always_fail(ctx):
            raise RuntimeError("boom")

        steps = [
            Step("draft_po", lambda ctx: {"po": "PO-1"}),
            Step("validate_po", always_fail, depends_on=("draft_po",),
                 max_attempts=1, base_delay=0.0),
        ]
        workflow = GatedWorkflow("po-approval", steps, {})
        runner, _p, _e = make_router(base, clock=clock, workflow=workflow,
                                     sleep_fn=lambda s: None)
        out = runner.run("m1")
        check(out.status == "failed", f"got {out.status}")
        kinds = _kinds(runner, "m1")
        check("step_retried" not in kinds, "a retry happened with max_attempts=1")
        check("run_failed" in kinds, "no run_failed event")
        state = _load_checkpoint(base, "m1")
        check(state["steps"]["validate_po"]["attempts"] == 1, "attempt count wrong")


def D29():
    """Step fails twice then succeeds: attempts 3, delays follow the formula."""
    with _base() as base:
        clock = FakeClock()
        delays = []
        workflow = _po_workflow(flaky_failures=2)
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow,
                                          sleep_fn=delays.append)
        out = runner.run("r29")
        check(out.status == "paused", f"got {out.status}")
        check(delays == [0.1, 0.2], f"backoff delays wrong: {delays}")
        state = _load_checkpoint(base, "r29")
        check(state["steps"]["validate_po"]["attempts"] == 3, "attempt count wrong")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("r29")
        check(out.status == "completed", f"got {out.status}")


def D30():
    """Downstream steps see upstream results: validate reads the draft PO."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(flaky_failures=0)
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("r30")
        check(out.status == "paused", f"got {out.status}")
        state = _load_checkpoint(base, "r30")
        check(state["steps"]["validate_po"]["result"]["line_total_usd"] == 50000,
              "validate result wrong")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("r30")
        check(out.status == "completed", f"got {out.status}")
        state = _load_checkpoint(base, "r30")
        check(state["steps"]["issue_po"]["result"]["po_number"] == "PO-2026-1042",
              "issue did not see the draft result")
        check(state["steps"]["record_po"]["result"]["po_number"] == "PO-2026-1042",
              "record did not see the issue result")


def D31():
    """Workflow with no gates runs straight through, never pauses."""
    with _base() as base:
        clock = FakeClock()
        dasm = import_dasm()
        Step = dasm.Step
        steps = [
            Step("draft_po", lambda ctx: {"po": "PO-1"}),
            Step("validate_po", lambda ctx: {"valid": True},
                 depends_on=("draft_po",)),
            Step("record_po", lambda ctx: {"record": "ok"},
                 depends_on=("validate_po",)),
        ]
        workflow = GatedWorkflow("po-approval", steps, {})
        runner, _p, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("ng")
        check(out.status == "completed", f"got {out.status}")
        check(out.pending_request_id is None, "a request was created")
        check("gate_requested" not in _kinds(runner, "ng"), "gate event appeared")


def D32():
    """Gate on a later step: issue runs before the gate, record waits for approval."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(gated=("record_po",))
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("r32")
        check(out.status == "paused", f"got {out.status}")
        state = _load_checkpoint(base, "r32")
        check(state["steps"]["issue_po"]["status"] == "succeeded",
              "issue should have run before the gate")
        check(state["steps"]["record_po"]["status"] == "pending", "record ran early")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("r32")
        check(out.status == "completed", f"got {out.status}")


def D33():
    """Gate declared for an unknown step is rejected at workflow build time."""
    dasm = import_dasm()
    Step = dasm.Step
    steps = [Step("draft_po", lambda ctx: {"po": "PO-1"})]
    try:
        GatedWorkflow("po-approval", steps, {"issue_po": GateSpec(
            action="Issue", risk="critical",
            policy=GatePolicy(ttl_seconds=60, escalate_to=ESCALATE_TO))})
    except ValueError:
        return
    raise AssertionError("gate for an unknown step was accepted")


def D34():
    """Two independent runs share nothing: approve one, deny the other."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e = make_router(base, clock=clock)
        out_a = runner.run("ra")
        out_b = runner.run("rb")
        check(out_a.pending_request_id != out_b.pending_request_id,
              "two runs share a request id")
        primary.decide(out_a.pending_request_id, "approve", by="nitish")
        primary.decide(out_b.pending_request_id, "deny", by="nitish",
                       reason="no")
        check(runner.check("ra").status == "completed", "run A did not complete")
        check(runner.check("rb").status == "denied", "run B was not denied")
        check(runner.status("ra")["status"] == "completed", "status A wrong")
        check(runner.status("rb")["status"] == "denied", "status B wrong")
        check(runner.verify_trail("ra")[0] and runner.verify_trail("rb")[0],
              "a trail failed verification")


def D35():
    """status() reports steps, pending request, and the denied reason."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        status = runner.status("r1")
        check(status["status"] == "paused", "status wrong")
        check(status["pending_request_id"] == out.pending_request_id,
              "pending request id wrong")
        check(status["steps"]["draft_po"] == "succeeded", "draft step wrong")
        check(status["steps"]["issue_po"] == "pending", "issue step wrong")
        check(status["denied_reason"] is None, "denied reason set before denial")
        primary.decide(out.pending_request_id, "deny", by="nitish",
                       reason="over budget")
        runner.check("r1")
        status = runner.status("r1")
        check(status["status"] == "denied", "status wrong after deny")
        check(status["denied_reason"] == "over budget", "denied reason wrong")
        check(status["pending_request_id"] is None, "pending request not cleared")


def _completed_trail(base, clock=None, run_id="tr1"):
    """Run an approve-path run to completion. Returns the runner."""
    clock = clock or FakeClock()
    runner, primary, _esc = make_router(base, clock=clock)
    out = runner.run(run_id)
    check(out.status == "paused", f"got {out.status}")
    primary.decide(out.pending_request_id, "approve", by="nitish")
    out = runner.check(run_id)
    check(out.status == "completed", f"got {out.status}")
    return runner


def _tamper_trail(base, run_id, mutate):
    path = base / "runs" / run_id / "trail.jsonl"
    lines = path.read_text().splitlines()
    lines = mutate(lines)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def D36():
    """T11: trail hash chain verifies, sequences increase from 1."""
    with _base() as base:
        runner = _completed_trail(base)
        ok, problems = runner.verify_trail("tr1")
        check(ok, f"verify failed: {problems}")
        events = runner.trail_events("tr1")
        seqs = [e["seq"] for e in events]
        check(seqs == list(range(1, len(events) + 1)), f"sequences wrong: {seqs}")
        check(events[0]["prev_hash"] == "0" * 64, "first prev_hash wrong")
        for prev, cur in zip(events, events[1:]):
            check(cur["prev_hash"] == prev["hash"], "chain link broken")
        kinds = [e["event"] for e in events]
        for expected in ("run_started", "step_succeeded", "gate_requested",
                         "gate_approved", "run_completed"):
            check(expected in kinds, f"missing {expected}: {kinds}")


def D37():
    """T12, alter: changing one event field breaks verification at that seq."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            event = json.loads(lines[2])
            event["step"] = "tampered-step"
            lines[2] = json.dumps(event, sort_keys=True)
            return lines

        _tamper_trail(base, "tr1", mutate)
        ok, problems = runner.verify_trail("tr1")
        check(not ok, "tampered trail verified")
        check(any("seq 3" in p for p in problems), f"problem misnamed: {problems}")


def D38():
    """T12, delete: removing one middle event breaks verification."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            del lines[2]
            return lines

        _tamper_trail(base, "tr1", mutate)
        ok, problems = runner.verify_trail("tr1")
        check(not ok, "trail with a deleted event verified")
        check(any("seq" in p for p in problems), f"problem misnamed: {problems}")


def D39():
    """T13: export is a single JSON file with every event in order."""
    with _base() as base:
        runner = _completed_trail(base)
        out_path = base / "exports" / "tr1-trail.json"
        runner.export_trail("tr1", out_path)
        check(out_path.exists(), "export file missing")
        payload = json.loads(out_path.read_text())
        events = runner.trail_events("tr1")
        check(payload["run_id"] == "tr1", "run_id wrong")
        check(payload["event_count"] == len(events), "event count wrong")
        check(payload["chain_valid"] is True, "chain_valid wrong")
        check(payload["events"] == events, "exported events differ from the trail")
        check(payload["verification_problems"] == [], "problems listed on a good trail")


def D40():
    """Re-exporting the same run produces identical event content."""
    with _base() as base:
        runner = _completed_trail(base)
        first = base / "exports" / "a.json"
        second = base / "exports" / "b.json"
        runner.export_trail("tr1", first)
        runner.export_trail("tr1", second)
        a = json.loads(first.read_text())
        b = json.loads(second.read_text())
        check(a["events"] == b["events"], "re-export changed the events")


def D41():
    """An empty trail verifies with zero problems."""
    with _base() as base:
        trail = AccountabilityTrail(base / "empty-run")
        ok, problems = trail.verify()
        check(ok and problems == [], f"empty trail failed: {problems}")
        check(trail.events() == [], "empty trail has events")


def D42():
    """Tampering with the first event is detected at seq 1."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            event = json.loads(lines[0])
            event["workflow"] = "tampered-workflow"
            lines[0] = json.dumps(event, sort_keys=True)
            return lines

        _tamper_trail(base, "tr1", mutate)
        ok, problems = runner.verify_trail("tr1")
        check(not ok and any("seq 1" in p for p in problems),
              f"first-event tamper missed: {problems}")


def D43():
    """Tampering with the last event is detected at its seq."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            event = json.loads(lines[-1])
            event["run_id"] = "tampered-run"
            lines[-1] = json.dumps(event, sort_keys=True)
            return lines

        _tamper_trail(base, "tr1", mutate)
        events = runner.trail_events("tr1")
        ok, problems = runner.verify_trail("tr1")
        check(not ok and any(f"seq {len(events)}" in p for p in problems),
              f"last-event tamper missed: {problems}")


def D44():
    """Deleting the first event is detected."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            del lines[0]
            return lines

        _tamper_trail(base, "tr1", mutate)
        ok, problems = runner.verify_trail("tr1")
        check(not ok, "trail with the first event deleted verified")


def D45():
    """Deleting the last event is detected."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            del lines[-1]
            return lines

        _tamper_trail(base, "tr1", mutate)
        ok, problems = runner.verify_trail("tr1")
        check(not ok, "trail with the last event deleted verified")


def D46():
    """Swapping two middle events is detected (hash chain order matters)."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            lines[2], lines[3] = lines[3], lines[2]
            return lines

        _tamper_trail(base, "tr1", mutate)
        ok, problems = runner.verify_trail("tr1")
        check(not ok, "reordered trail verified")


def D47():
    """Export of a tampered trail records chain_valid false and names the problem."""
    with _base() as base:
        runner = _completed_trail(base)

        def mutate(lines):
            event = json.loads(lines[2])
            event["step"] = "tampered-step"
            lines[2] = json.dumps(event, sort_keys=True)
            return lines

        _tamper_trail(base, "tr1", mutate)
        out_path = base / "exports" / "bad.json"
        runner.export_trail("tr1", out_path)
        payload = json.loads(out_path.read_text())
        check(payload["chain_valid"] is False, "tampered export claims valid")
        check(len(payload["verification_problems"]) > 0, "no problems recorded")
        check(any("seq 3" in p for p in payload["verification_problems"]),
              f"problem misnamed: {payload['verification_problems']}")


def D48():
    """Export and verify of an unknown run raise UnknownRunError (see D25)."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e = make_router(base, clock=clock)
        try:
            runner.export_trail("ghost", base / "ghost.json")
        except UnknownRunError:
            pass
        else:
            raise AssertionError("export of an unknown run did not raise")
        try:
            runner.verify_trail("ghost")
        except UnknownRunError:
            pass
        else:
            raise AssertionError("verify of an unknown run did not raise")


def D49():
    """A fresh trail instance reloads existing events and continues the chain."""
    with _base() as base:
        run_dir = base / "runs" / "t49"
        run_dir.mkdir(parents=True)
        trail = AccountabilityTrail(run_dir)
        trail.append("run_started", run_id="t49")
        trail.append("step_succeeded", run_id="t49", step="draft_po")
        fresh = AccountabilityTrail(run_dir)
        event = fresh.append("gate_requested", run_id="t49", step="issue_po")
        check(event["seq"] == 3, f"seq did not continue: {event['seq']}")
        check(event["prev_hash"] == trail.events()[1]["hash"], "chain did not continue")
        ok, problems = fresh.verify()
        check(ok, f"reloaded trail failed verification: {problems}")
        check([e["seq"] for e in fresh.events()] == [1, 2, 3], "events wrong")


def D50():
    """Full approve run: trail order is run_started first, run_completed last."""
    with _base() as base:
        runner = _completed_trail(base)
        kinds = _kinds(runner, "tr1")
        check(kinds[0] == "run_started", f"first event wrong: {kinds[0]}")
        check(kinds[-1] == "run_completed", f"last event wrong: {kinds[-1]}")
        check(kinds.index("gate_requested") < kinds.index("gate_approved"),
              "gate order wrong")
        succeeded = [e["step"] for e in runner.trail_events("tr1")
                     if e["event"] == "step_succeeded"]
        check(succeeded == ["draft_po", "validate_po", "issue_po", "record_po"],
              f"step order wrong: {succeeded}")


def D51():
    """T14, Slack leg: mock files carry the mock marker and banner."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e = make_router(base, clock=clock)
        out = runner.run("ch1")
        check(out.status == "paused", f"got {out.status}")
        payload = json.loads(
            (base / "mock-slack" / "requests" / f"{out.pending_request_id}.json")
            .read_text())
        check(payload["mock"] is True, "mock marker missing")
        check(payload["channel"] == "mock-slack", "channel wrong")
        check("MOCK SLACK" in payload["rendered"]["text"], "banner missing")
        check("no message leaves this box" in payload["rendered"]["text"],
              "banner text wrong")


def D52():
    """T14, Teams leg: escalation files carry the mock marker and banner."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e = make_router(base, clock=clock)
        out = runner.run("ch2")
        clock.advance(61)
        out = runner.check("ch2")
        payload = json.loads(
            (base / "mock-teams" / "requests" / f"{out.pending_request_id}.json")
            .read_text())
        check(payload["mock"] is True, "mock marker missing")
        check(payload["channel"] == "mock-teams", "channel wrong")
        check("MOCK TEAMS" in payload["rendered"]["text"], "banner missing")


def D53():
    """Mock channels round-trip a decision; each decision is polled once."""
    with _base() as base:
        slack = MockSlackChannel(base / "mock-slack")
        teams = MockTeamsChannel(base / "mock-teams")
        _runner, req_id = _paused_request_id(base)
        dec = slack.decide(req_id, "deny", by="nitish", reason="no")
        check(dec.decision == "deny", "decision wrong")
        check([d.request_id for d in slack.poll_decisions()] == [req_id],
              "poll missed the decision")
        check(slack.poll_decisions() == [], "decision polled twice")
        try:
            teams.decide("no-such-request", "approve", by="nitish")
        except Exception:
            pass
        else:
            raise AssertionError("decide on an unknown request did not raise")


def _paused_request_id(base):
    clock = FakeClock()
    runner, _p, _e = make_router(base, clock=clock)
    out = runner.run("ch1")
    check(out.status == "paused", f"got {out.status}")
    return runner, out.pending_request_id


def D54():
    """T14: no network imports anywhere in the approval_gate package."""
    package = Path(__file__).resolve().parents[1] / "approval_gate"
    banned = re.compile(
        r"^\s*(import\s+(socket|http\.client|urllib|requests)|"
        r"from\s+(socket|http\.client|urllib|requests)\b)", re.MULTILINE)
    for path in sorted(package.glob("*.py")):
        text = path.read_text()
        check(banned.search(text) is None, f"network import in {path.name}")


def D55():
    """T15: Telegram adapter sends with buttons and reads callbacks."""
    hitl = import_hitl()
    transport = FakeTelegramTransport()
    channel = telegram_channel(transport, chat_id="12345")
    req = hitl.ApprovalRequest.create(
        workflow="po-approval", run_id="tg1", step="issue_po",
        action="Issue PO-1", risk="critical",
        details={"amount_usd": 50000}, ttl_seconds=60)
    channel.send(req)
    check(len(transport.sent) == 1, "nothing sent")
    sent = transport.sent[0]
    check(sent["chat_id"] == "12345", "chat id wrong")
    check("Issue PO-1" in sent["text"], "action missing from text")
    buttons = sent["reply_markup"]["inline_keyboard"][0]
    check({b["text"] for b in buttons} == {"✅ Approve", "❌ Deny"},
          f"buttons wrong: {buttons}")
    transport.tap("approve", req.id)
    decisions = channel.poll_decisions()
    check(len(decisions) == 1, "callback not read")
    check(decisions[0].request_id == req.id, "request id wrong")
    check(decisions[0].decision == "approve", "verdict wrong")
    check(decisions[0].by == "nitish", "decider wrong")
    transport.tap("deny", "apr-unknown")
    decisions = channel.poll_decisions()
    check(decisions[0].request_id == "apr-unknown", "unknown id not passed through")
    check(decisions[0].decision == "deny", "deny verdict wrong")


def D56():
    """Telegram channel needs a transport and a chat id."""
    hitl = import_hitl()
    try:
        hitl.TelegramChannel(transport=None, chat_id="123")
    except ValueError:
        pass
    else:
        raise AssertionError("None transport accepted")
    try:
        hitl.TelegramChannel(transport=FakeTelegramTransport(), chat_id="  ")
    except ValueError:
        pass
    else:
        raise AssertionError("blank chat id accepted")


def D57():
    """Deciding an unknown request raises on the mock channel."""
    with _base() as base:
        slack = MockSlackChannel(base / "mock-slack")
        try:
            slack.decide("apr-nope", "approve", by="nitish")
        except Exception:
            return
        raise AssertionError("decide on an unknown request did not raise")


def D58():
    """A malformed decision file is ignored on poll, not a crash."""
    with _base() as base:
        slack = MockSlackChannel(base / "mock-slack")
        (base / "mock-slack" / "decisions" / "apr-bad.json").write_text(
            "{not json", encoding="utf-8")
        check(slack.poll_decisions() == [], "malformed decision file polled")


def D59():
    """The consumed marker stops a decision being polled twice."""
    with _base() as base:
        _runner, req_id = _paused_request_id(base)
        slack = MockSlackChannel(base / "mock-slack")
        slack.decide(req_id, "approve", by="nitish")
        check(len(slack.poll_decisions()) == 1, "first poll missed it")
        check(slack.poll_decisions() == [], "second poll returned it again")
        marker = base / "mock-slack" / "decisions" / f"{req_id}.consumed"
        check(marker.exists(), "consumed marker missing")


def D60():
    """EscalationRouter needs a named human."""
    with _base() as base:
        primary = MockSlackChannel(base / "mock-slack")
        escalation = MockTeamsChannel(base / "mock-teams")
        for bad in ("", "   "):
            try:
                EscalationRouter(primary, escalation, bad)
            except ValueError:
                continue
            raise AssertionError(f"router accepted escalate_to={bad!r}")


def D61():
    """Router sends to primary; send_escalated names the human and uses the other channel."""
    with _base() as base:
        router, primary, escalation = _router_for(base)
        hitl = import_hitl()
        req = hitl.ApprovalRequest.create(
            workflow="po-approval", run_id="r61", step="issue_po",
            action="Issue PO-1", risk="critical",
            details={"amount_usd": 50000}, ttl_seconds=60)
        router.send(req)
        check(len(primary.pending_requests()) == 1, "send missed the primary")
        check(len(escalation.pending_requests()) == 0, "send hit the escalation")
        router.send_escalated(req)
        check(len(escalation.pending_requests()) == 1, "escalation send missed")
        sent = escalation.pending_requests()[0]["request"]
        check(sent["details"]["escalated_to"] == ESCALATE_TO,
              "escalated_to not added to the details")


def D62():
    """Router poll merges both channels and dedupes one request id."""
    with _base() as base:
        router, primary, escalation = _router_for(base)
        hitl = import_hitl()
        req = hitl.ApprovalRequest.create(
            workflow="po-approval", run_id="r62", step="issue_po",
            action="Issue PO-1", risk="critical",
            details={"amount_usd": 50000}, ttl_seconds=60)
        primary.send(req)
        escalation.send(req)
        primary.decide(req.id, "approve", by="nitish")
        escalation.decide(req.id, "approve", by="nitish")
        decisions = router.poll_decisions()
        check(len(decisions) == 1, f"expected 1 deduped decision, got {len(decisions)}")
        check(decisions[0].request_id == req.id, "wrong request id")


def _fresh_crash_runner(base, slow_step):
    from tests.helpers import build_crash_workflow

    router, primary, _esc = _router_for(base)
    workflow = build_crash_workflow(slow_step, 0)
    return ApprovalGateRunner(workflow, base / "runs", router), primary


def D63():
    """T7: crash mid-step (SIGKILL), resume, complete; interrupted step runs twice."""
    with _base() as base:
        proc = _spawn_shipped_crash_target("run", base, "c1", "issue", 20)
        out, err = proc.communicate(timeout=30)
        check(out.strip() == "paused", f"worker output: {out!r} {err!r}")
        runner, primary = _fresh_crash_runner(base, "issue")
        state = _load_checkpoint(base, "c1")
        primary.decide(state["pending_request_id"], "approve", by="nitish")
        proc = _spawn_shipped_crash_target("check", base, "c1", "issue", 20)
        _kill_mid_step(proc, base, "c1", "issue_po")
        state = _load_checkpoint(base, "c1")
        check(state["steps"]["issue_po"]["status"] == "running",
              "issue not left running after the kill")
        check(state["steps"]["draft_po"]["status"] == "succeeded",
              "draft lost after the kill")
        out = runner.resume("c1")
        check(out.status == "completed", f"got {out.status}: {out.note}")
        state = _load_checkpoint(base, "c1")
        attempts = {n: s["attempts"] for n, s in state["steps"].items()}
        check(attempts["draft_po"] == 1, f"draft re-ran: {attempts}")
        check(attempts["validate_po"] == 1, f"validate re-ran: {attempts}")
        check(attempts["issue_po"] == 2, f"issue attempts wrong: {attempts}")
        check(attempts["record_po"] == 1, f"record attempts wrong: {attempts}")
        kinds = _kinds(runner, "c1")
        check("crash_detected" in kinds, "no crash_detected event")
        check(kinds.index("crash_detected") < kinds.index("run_completed"),
              "crash event after completion")
        crashed = [e for e in runner.trail_events("c1")
                   if e["event"] == "crash_detected"]
        check(crashed[0]["step"] == "issue_po", "crash names the wrong step")
        ok, problems = runner.verify_trail("c1")
        check(ok, f"trail failed verification after crash/resume: {problems}")


def D64():
    """T8: crash before the gate resumes into the gate, then approves."""
    with _base() as base:
        proc = _spawn_shipped_crash_target("run", base, "c2", "draft", 20)
        _kill_mid_step(proc, base, "c2", "draft_po")
        runner, primary = _fresh_crash_runner(base, "draft")
        out = runner.resume("c2")
        check(out.status == "paused", f"got {out.status} after resume")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("c2")
        check(out.status == "completed", f"got {out.status}")
        state = _load_checkpoint(base, "c2")
        attempts = {n: s["attempts"] for n, s in state["steps"].items()}
        check(attempts["draft_po"] == 2, f"draft attempts wrong: {attempts}")
        check(attempts["validate_po"] == 1, f"validate attempts wrong: {attempts}")
        check(attempts["issue_po"] == 1, f"issue attempts wrong: {attempts}")
        kinds = _kinds(runner, "c2")
        for first, second in (("run_started", "crash_detected"),
                              ("crash_detected", "gate_requested"),
                              ("gate_requested", "gate_approved"),
                              ("gate_approved", "run_completed")):
            check(kinds.index(first) < kinds.index(second),
                  f"{first} must precede {second}: {kinds}")


def D65():
    """T16: checkpoint is never torn JSON after a SIGKILL; load succeeds."""
    with _base() as base:
        proc = _spawn_shipped_crash_target("run", base, "c3", "draft", 20)
        _kill_mid_step(proc, base, "c3", "draft_po")
        path = base / "runs" / "c3" / "checkpoint.json"
        state = json.loads(path.read_text())
        check(state["run_id"] == "c3", "run id wrong after kill")
        check("steps" in state, "steps missing after kill")
        runner, _primary = _fresh_crash_runner(base, "draft")
        out = runner.resume("c3")
        check(out.status == "paused", f"got {out.status} after resume")


def D66():
    """Crash during record_po (post-gate): resume re-runs only record."""
    with _base() as base:
        worker = _write_crash_worker(base)
        proc = _spawn_worker(worker, "run", base, "c4", "record", 20)
        out, err = proc.communicate(timeout=30)
        check(out.strip() == "paused", f"worker output: {out!r} {err!r}")
        router, primary, _esc = _router_for(base)
        workflow = _po_workflow(slow_step="record", slow_seconds=0)
        runner = ApprovalGateRunner(workflow, base / "runs", router)
        state = _load_checkpoint(base, "c4")
        primary.decide(state["pending_request_id"], "approve", by="nitish")
        proc = _spawn_worker(worker, "check", base, "c4", "record", 20)
        _kill_mid_step(proc, base, "c4", "record_po")
        out = runner.resume("c4")
        check(out.status == "completed", f"got {out.status}: {out.note}")
        state = _load_checkpoint(base, "c4")
        attempts = {n: s["attempts"] for n, s in state["steps"].items()}
        check(attempts == {"draft_po": 1, "validate_po": 1, "issue_po": 1,
                           "record_po": 2}, f"attempts wrong: {attempts}")
        ok, problems = runner.verify_trail("c4")
        check(ok, f"trail failed verification: {problems}")


def D67():
    """Resume on a paused run with no crash appends no crash event."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        before = len(runner.trail_events("r1"))
        out = runner.resume("r1")
        check(out.status == "paused", f"got {out.status}")
        kinds = _kinds(runner, "r1")
        check("crash_detected" not in kinds, "crash invented for a clean resume")
        check("run_resumed" not in kinds, "resume event without a crash")
        check(len(runner.trail_events("r1")) == before, "trail grew on clean resume")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        check(runner.check("r1").status == "completed", "run did not complete")


def _cli(args, base, extra_env=None):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(base), EVAL_DIR, PROJECT_ROOT])
    return subprocess.run(
        [sys.executable, "-m", "approval_gate", "--base-dir", str(base)] + args,
        capture_output=True, text=True, cwd=PROJECT_ROOT, env=env, timeout=120)


def D68():
    """CLI: run, status, decide, check end to end on the fast workflow."""
    with _base() as base:
        (base / "fastwf.py").write_text(
            "from cases import _po_workflow\n\n"
            "def build():\n"
            "    return _po_workflow(ttl_seconds=60, flaky_failures=0)\n",
            encoding="utf-8")
        proc = _cli(["--workflow", "fastwf:build", "run", "--run-id", "cli1"], base)
        check(proc.returncode == 0, f"cli run failed: {proc.stdout} {proc.stderr}")
        check("paused" in proc.stdout, f"run output: {proc.stdout}")
        req_id = proc.stdout.strip().split("pending request: ")[-1].strip()
        proc = _cli(["--workflow", "fastwf:build", "status", "--run-id", "cli1"], base)
        check(proc.returncode == 0, f"cli status failed: {proc.stderr}")
        status = json.loads(proc.stdout)
        check(status["status"] == "paused", f"status wrong: {status}")
        check(status["pending_request_id"] == req_id, "request id mismatch")
        proc = _cli(["--workflow", "fastwf:build", "decide", "--request-id", req_id,
                     "--decision", "approve", "--by", "nitish",
                     "--reason", "looks good"], base)
        check(proc.returncode == 0, f"cli decide failed: {proc.stdout} {proc.stderr}")
        check("recorded approve" in proc.stdout, f"decide output: {proc.stdout}")
        proc = _cli(["--workflow", "fastwf:build", "check", "--run-id", "cli1"], base)
        check(proc.returncode == 0, f"cli check failed: {proc.stdout} {proc.stderr}")
        check("completed" in proc.stdout, f"check output: {proc.stdout}")


def D69():
    """CLI: trail prints the chain verdict; export writes a valid single file."""
    with _base() as base:
        (base / "fastwf.py").write_text(
            "from cases import _po_workflow\n\n"
            "def build():\n"
            "    return _po_workflow(ttl_seconds=60, flaky_failures=0)\n",
            encoding="utf-8")
        proc = _cli(["--workflow", "fastwf:build", "run", "--run-id", "cli2"], base)
        req_id = proc.stdout.strip().split("pending request: ")[-1].strip()
        _cli(["--workflow", "fastwf:build", "decide", "--request-id", req_id,
              "--decision", "approve", "--by", "nitish"], base)
        _cli(["--workflow", "fastwf:build", "check", "--run-id", "cli2"], base)
        proc = _cli(["--workflow", "fastwf:build", "trail", "--run-id", "cli2"], base)
        check(proc.returncode == 0, f"cli trail failed: {proc.stderr}")
        check("chain valid: True" in proc.stdout, f"trail output: {proc.stdout}")
        check("run_completed" in proc.stdout, "run_completed missing from trail")
        out_path = base / "cli2-trail.json"
        proc = _cli(["--workflow", "fastwf:build", "export", "--run-id", "cli2",
                     "--out", str(out_path)], base)
        check(proc.returncode == 0, f"cli export failed: {proc.stderr}")
        payload = json.loads(out_path.read_text())
        check(payload["chain_valid"] is True, "exported chain invalid")
        check(payload["event_count"] == len(payload["events"]) > 0,
              "export event count wrong")


def D70():
    """Demo runs end to end: 4 scenarios, evidence.txt written, export valid."""
    env = dict(os.environ)
    env["PYTHONPATH"] = PROJECT_ROOT
    proc = subprocess.run(
        [sys.executable, "demo/demo.py"], capture_output=True, text=True,
        cwd=PROJECT_ROOT, env=env, timeout=300)
    check(proc.returncode == 0,
          f"demo failed: {proc.stdout[-2000:]} {proc.stderr[-2000:]}")
    evidence = (Path(PROJECT_ROOT) / "demo" / "evidence.txt").read_text()
    for line in ("Scenario 1: approve", "Scenario 2: deny",
                 "Scenario 3: timeout, then escalate",
                 "Scenario 4: crash mid-step",
                 "PASS: PO issued after approval",
                 "PASS: run denied; issue_po and record_po never executed.",
                 "PASS: gate timed out, escalated to the named human",
                 "PASS: crash survived, resume completed"):
        check(line in evidence, f"evidence missing: {line}")
    check(evidence.count("PASS:") == 4, "not all four scenarios passed")
    exported = json.loads(
        (Path(PROJECT_ROOT) / "demo" / "exports" / "s4-crash-trail.json")
        .read_text())
    check(exported["chain_valid"] is True, "demo export chain invalid")
    check(exported["event_count"] == len(exported["events"]) > 0,
          "demo export event count wrong")


# ---------------------------------------------------------------------------
# Holdout cases H01-H30: new scenarios, never used to tune the code.
# ---------------------------------------------------------------------------

def H01():
    """Approve with an empty reason completes; the trail records the empty reason."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "approve", by="nitish", reason="")
        out = runner.check("r1")
        check(out.status == "completed", f"got {out.status}")
        approved = [e for e in runner.trail_events("r1")
                    if e["event"] == "gate_approved"][0]
        check(approved["by"] == "nitish", "approver wrong")
        check(approved["reason"] == "", "reason should be empty")


def H02():
    """Deny with an empty reason falls back to 'denied by <name>'."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "deny", by="nitish", reason="")
        out = runner.check("r1")
        check(out.status == "denied", f"got {out.status}")
        state = _load_checkpoint(base, "r1")
        check(state["denied_reason"] == "denied by nitish",
              f"denied reason wrong: {state['denied_reason']}")


def H03():
    """Gate on the first step: the run pauses before any step executes."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(gated=("draft_po",))
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("h03")
        check(out.status == "paused", f"got {out.status}")
        state = _load_checkpoint(base, "h03")
        check(all(s["status"] == "pending" for s in state["steps"].values()),
              "a step ran before the first-step gate")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("h03")
        check(out.status == "completed", f"got {out.status}")


def H04():
    """Two gates in one workflow: each pauses, each approves, run completes."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(gated=("validate_po", "issue_po"))
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("h04")
        check(out.status == "paused", f"got {out.status} at the first gate")
        state = _load_checkpoint(base, "h04")
        check(state["steps"]["draft_po"]["status"] == "succeeded", "draft did not run")
        check(state["steps"]["validate_po"]["status"] == "pending",
              "validate ran before its gate")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("h04")
        check(out.status == "paused", f"got {out.status} at the second gate")
        check(out.pending_request_id is not None, "no second request")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("h04")
        check(out.status == "completed", f"got {out.status}")
        kinds = _kinds(runner, "h04")
        check(kinds.count("gate_requested") == 2, f"gate requests: {kinds}")
        check(kinds.count("gate_approved") == 2, f"gate approvals: {kinds}")


def H05():
    """TTL of 1 second: advancing 1 second expires the gate."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(ttl_seconds=1)
        runner, _p, _e, out = _paused(base, clock, workflow=workflow)
        first_req = out.pending_request_id
        clock.advance(1)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status}")
        check(out.pending_request_id != first_req,
              "no escalation after the 1s TTL")


def H06():
    """TTL of one hour: advancing 3599 seconds does not expire the gate."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(ttl_seconds=3600)
        runner, _p, _e, out = _paused(base, clock, workflow=workflow)
        first_req = out.pending_request_id
        clock.advance(3599)
        out = runner.check("r1")
        check(out.status == "paused", f"got {out.status}")
        check(out.pending_request_id == first_req, "request changed before expiry")


def H07():
    """Escalation to a different named human names him on the request and trail."""
    other = "Arjun Mehta, CTO"
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(ttl_seconds=60, escalate_to=other)
        runner, _p, escalation = _runner_for(base, workflow, clock=clock,
                                             escalate_to=other)
        out = runner.run("h07")
        check(out.status == "paused", f"got {out.status}")
        clock.advance(61)
        out = runner.check("h07")
        follow = json.loads(
            (base / "mock-teams" / "requests"
             / f"{out.pending_request_id}.json").read_text())
        check(follow["request"]["details"]["escalated_to"] == other,
              "follow-up names the wrong human")
        check(other in follow["rendered"]["text"], "name missing from text")
        esc = [e for e in runner.trail_events("h07")
               if e["event"] == "gate_escalated"][0]
        check(esc["escalated_to"] == other, "trail names the wrong human")


def H08():
    """Channels swapped: first request on mock Teams, escalation on mock Slack."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(ttl_seconds=60)
        runner, primary, escalation = _runner_for(base, workflow, clock=clock,
                                                  primary="teams",
                                                  escalation="slack")
        out = runner.run("h08")
        check(out.status == "paused", f"got {out.status}")
        check(len(primary.pending_requests()) == 1, "first request not on Teams")
        check(primary.pending_requests()[0]["channel"] == "mock-teams",
              "primary channel wrong")
        clock.advance(61)
        out = runner.check("h08")
        check(len(escalation.pending_requests()) == 1, "escalation not on Slack")
        check(escalation.pending_requests()[0]["channel"] == "mock-slack",
              "escalation channel wrong")
        escalation.decide(out.pending_request_id, "approve", by="Priya Sharma")
        check(runner.check("h08").status == "completed", "run did not complete")


def H09():
    """The escalation approver may approve the first request before expiry."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "approve", by="Priya Sharma",
                       reason="covering for nitish")
        out = runner.check("r1")
        check(out.status == "completed", f"got {out.status}")
        approved = [e for e in runner.trail_events("r1")
                    if e["event"] == "gate_approved"][0]
        check(approved["by"] == "Priya Sharma", "approver wrong")


def H10():
    """Repeated checks with no decision: still paused, same request, no trail growth."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e, out = _paused(base, clock)
        first_req = out.pending_request_id
        before = len(runner.trail_events("r1"))
        for _ in range(3):
            out = runner.check("r1")
            check(out.status == "paused", f"got {out.status}")
            check(out.pending_request_id == first_req, "request changed")
        check(len(runner.trail_events("r1")) == before,
              "idle checks appended trail events")


def H11():
    """Second check after denial is a no-op."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "deny", by="nitish", reason="no")
        runner.check("r1")
        out = runner.check("r1")
        check(out.status == "denied" and out.note == "already final",
              f"re-check not a no-op: {out.status} / {out.note}")


def H12():
    """Resume on a denied run is a no-op; the run stays denied."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "deny", by="nitish", reason="no")
        runner.check("r1")
        out = runner.resume("r1")
        check(out.status == "denied" and out.note == "already final",
              f"resume changed a denied run: {out.status}")


def H13():
    """Resume on a failed run is a no-op; the run stays failed."""
    with _base() as base:
        clock = FakeClock()
        dasm = import_dasm()
        Step = dasm.Step

        def always_fail(ctx):
            raise RuntimeError("vendor lookup down")

        steps = [
            Step("draft_po", lambda ctx: {"po": "PO-1"}),
            Step("validate_po", always_fail, depends_on=("draft_po",),
                 max_attempts=1, base_delay=0.0),
        ]
        workflow = GatedWorkflow("po-approval", steps, {})
        runner, _p, _e = make_router(base, clock=clock, workflow=workflow,
                                     sleep_fn=lambda s: None)
        out = runner.run("h13")
        check(out.status == "failed", f"got {out.status}")
        out = runner.resume("h13")
        check(out.status == "failed" and out.note == "already final",
              f"resume changed a failed run: {out.status}")


def H14():
    """Resume on a completed run is a no-op."""
    with _base() as base:
        runner = _completed_trail(base)
        out = runner.resume("tr1")
        check(out.status == "completed" and out.note == "already final",
              f"resume changed a completed run: {out.status}")


def H15():
    """Result flow: issue returns the draft PO number; record returns the issue one."""
    with _base() as base:
        clock = FakeClock()
        workflow = _po_workflow(flaky_failures=0)
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("h15")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("h15")
        check(out.status == "completed", f"got {out.status}")
        state = _load_checkpoint(base, "h15")
        check(state["steps"]["issue_po"]["result"]["po_number"] == "PO-2026-1042",
              "issue result wrong")
        check(state["steps"]["record_po"]["result"]["po_number"] == "PO-2026-1042",
              "record result wrong")


def H16():
    """Backoff cap: delays 1.0, 2.0, 2.0 with base 1.0, factor 10, cap 2.0."""
    with _base() as base:
        clock = FakeClock()
        dasm = import_dasm()
        Step = dasm.Step
        delays = []

        def flaky(ctx):
            if ctx["attempt"] <= 3:
                raise RuntimeError("flaky")
            return {"ok": True}

        steps = [
            Step("draft_po", lambda ctx: {"po": "PO-1"}),
            Step("validate_po", flaky, depends_on=("draft_po",),
                 max_attempts=4, base_delay=1.0, backoff_factor=10.0,
                 max_delay=2.0),
            Step("record_po", lambda ctx: {"record": "ok"},
                 depends_on=("validate_po",)),
        ]
        workflow = GatedWorkflow("po-approval", steps, {})
        runner, _p, _e = make_router(base, clock=clock, workflow=workflow,
                                     sleep_fn=delays.append)
        out = runner.run("h16")
        check(out.status == "completed", f"got {out.status}")
        check(delays == [1.0, 2.0, 2.0], f"delays wrong: {delays}")
        state = _load_checkpoint(base, "h16")
        check(state["steps"]["validate_po"]["attempts"] == 4, "attempt count wrong")


def H17():
    """A 50-event trail verifies with sequences 1 to 50."""
    with _base() as base:
        trail = AccountabilityTrail(base / "runs" / "long")
        for i in range(50):
            trail.append("step_succeeded", run_id="long", step=f"step-{i}")
        ok, problems = trail.verify()
        check(ok, f"50-event trail failed: {problems}")
        check([e["seq"] for e in trail.events()] == list(range(1, 51)),
              "sequences wrong")


def H18():
    """Tampering with an exported file does not affect the live trail."""
    with _base() as base:
        runner = _completed_trail(base)
        out_path = base / "exports" / "t.json"
        runner.export_trail("tr1", out_path)
        payload = json.loads(out_path.read_text())
        payload["events"][0]["step"] = "tampered"
        out_path.write_text(json.dumps(payload), encoding="utf-8")
        ok, problems = runner.verify_trail("tr1")
        check(ok, f"live trail broke after export tamper: {problems}")


def H19():
    """Exporting twice to the same path overwrites with identical events."""
    with _base() as base:
        runner = _completed_trail(base)
        out_path = base / "exports" / "same.json"
        runner.export_trail("tr1", out_path)
        first = json.loads(out_path.read_text())
        runner.export_trail("tr1", out_path)
        second = json.loads(out_path.read_text())
        check(first["events"] == second["events"], "re-export changed events")


def H20():
    """After escalation, each channel holds exactly its own request."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, escalation, out = _paused(base, clock)
        clock.advance(61)
        runner.check("r1")
        check(len(primary.pending_requests()) == 1, "primary count wrong")
        check(len(escalation.pending_requests()) == 1, "escalation count wrong")
        check(primary.pending_requests()[0]["request"]["id"]
              != escalation.pending_requests()[0]["request"]["id"],
              "both channels hold the same request")


def H21():
    """A decision file written by hand (not via decide()) is picked up by check."""
    with _base() as base:
        clock = FakeClock()
        runner, _p, _e, out = _paused(base, clock)
        req_id = out.pending_request_id
        decision = {"request_id": req_id, "decision": "approve", "by": "nitish",
                    "reason": "hand-written", "decided_at": "2026-11-24T12:00:00Z"}
        (base / "mock-slack" / "decisions" / f"{req_id}.json").write_text(
            json.dumps(decision), encoding="utf-8")
        out = runner.check("r1")
        check(out.status == "completed", f"got {out.status}: {out.note}")
        approved = [e for e in runner.trail_events("r1")
                    if e["event"] == "gate_approved"][0]
        check(approved["reason"] == "hand-written", "reason wrong")


def H22():
    """The approval decision is recorded in the checkpoint with step and decider."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        req_id = out.pending_request_id
        primary.decide(req_id, "approve", by="nitish", reason="ok")
        runner.check("r1")
        state = _load_checkpoint(base, "r1")
        check(req_id in state["decisions"], "decision not recorded")
        dec = state["decisions"][req_id]
        check(dec["decision"] == "approve", "verdict wrong")
        check(dec["by"] == "nitish", "decider wrong")
        check(dec["step"] == "issue_po", "step wrong")


def H23():
    """status() after a deny carries the denied reason and no pending request."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        primary.decide(out.pending_request_id, "deny", by="Priya Sharma",
                       reason="not this quarter")
        runner.check("r1")
        status = runner.status("r1")
        check(status["denied_reason"] == "not this quarter", "reason wrong")
        check(status["pending_request_id"] is None, "pending request not cleared")


def H24():
    """The workflow name is on the trail's first event and the export payload."""
    with _base() as base:
        runner = _completed_trail(base)
        events = runner.trail_events("tr1")
        check(events[0]["workflow"] == "po-approval", "trail workflow wrong")
        out_path = base / "exports" / "w.json"
        runner.export_trail("tr1", out_path)
        payload = json.loads(out_path.read_text())
        check(payload["workflow"] == "po-approval", "export workflow wrong")


def H25():
    """Every trail event carries the run id."""
    with _base() as base:
        runner = _completed_trail(base)
        for event in runner.trail_events("tr1"):
            check(event.get("run_id") == "tr1",
                  f"event seq {event.get('seq')} missing run_id")


def H26():
    """Gate details round-trip: the request file carries PO number, amount, vendor."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e, out = _paused(base, clock)
        payload = json.loads(
            (base / "mock-slack" / "requests" / f"{out.pending_request_id}.json")
            .read_text())
        details = payload["request"]["details"]
        check(details["po_number"] == "PO-2026-1042", "po_number wrong")
        check(details["amount_usd"] == 50000, "amount wrong")
        check(details["vendor"] == "Acme Office Supplies Ltd", "vendor wrong")
        check("PO-2026-1042" in payload["rendered"]["text"], "PO missing from text")


def H27():
    """Credential-looking details are redacted before the request is rendered."""
    with _base() as base:
        clock = FakeClock()
        dasm = import_dasm()
        Step = dasm.Step
        steps = [
            Step("draft_po", lambda ctx: {"po": "PO-1"}),
            Step("validate_po", lambda ctx: {"valid": True},
                 depends_on=("draft_po",)),
            Step("issue_po", lambda ctx: {"issued": True},
                 depends_on=("validate_po",)),
            Step("record_po", lambda ctx: {"record": "ok"},
                 depends_on=("issue_po",)),
        ]
        gates = {"issue_po": GateSpec(
            action="Issue PO-1", risk="critical",
            details={"amount_usd": 50000, "api_token": "SECRET-123",
                     "vendor": "Acme Office Supplies Ltd"},
            policy=GatePolicy(ttl_seconds=60, escalate_to=ESCALATE_TO))}
        workflow = GatedWorkflow("po-approval", steps, gates)
        runner, primary, _e = make_router(base, clock=clock, workflow=workflow)
        out = runner.run("h27")
        check(out.status == "paused", f"got {out.status}")
        payload = json.loads(
            (base / "mock-slack" / "requests" / f"{out.pending_request_id}.json")
            .read_text())
        check(payload["request"]["details"]["api_token"] == "[redacted]",
              "secret not redacted in the stored request")
        check("SECRET-123" not in payload["rendered"]["text"],
              "secret leaked into the rendered text")
        check("[redacted]" in payload["rendered"]["text"], "redaction marker missing")
        check(payload["request"]["details"]["amount_usd"] == 50000,
              "non-secret detail was redacted")


def H28():
    """Crash during validate_po (pre-gate slow step): resume, approve, complete."""
    with _base() as base:
        worker = _write_crash_worker(base)
        proc = _spawn_worker(worker, "run", base, "h28", "validate", 20)
        _kill_mid_step(proc, base, "h28", "validate_po")
        router, primary, _esc = _router_for(base)
        workflow = _po_workflow(slow_step="validate", slow_seconds=0)
        runner = ApprovalGateRunner(workflow, base / "runs", router)
        out = runner.resume("h28")
        check(out.status == "paused", f"got {out.status} after resume")
        primary.decide(out.pending_request_id, "approve", by="nitish")
        out = runner.check("h28")
        check(out.status == "completed", f"got {out.status}")
        state = _load_checkpoint(base, "h28")
        attempts = {n: s["attempts"] for n, s in state["steps"].items()}
        check(attempts["validate_po"] == 2, f"validate attempts wrong: {attempts}")
        check(attempts["draft_po"] == 1, f"draft attempts wrong: {attempts}")
        ok, problems = runner.verify_trail("h28")
        check(ok, f"trail failed verification: {problems}")


def H29():
    """Two runs on one router: deciding A leaves B paused on its own request."""
    with _base() as base:
        clock = FakeClock()
        runner, primary, _e = make_router(base, clock=clock)
        out_a = runner.run("ha")
        out_b = runner.run("hb")
        primary.decide(out_a.pending_request_id, "approve", by="nitish")
        check(runner.check("ha").status == "completed", "run A did not complete")
        out_b2 = runner.check("hb")
        check(out_b2.status == "paused", f"run B changed: {out_b2.status}")
        check(out_b2.pending_request_id == out_b.pending_request_id,
              "run B request changed")


def H30():
    """CLI decide on an unknown request exits 1 with 'no such request'."""
    with _base() as base:
        (base / "fastwf.py").write_text(
            "from cases import _po_workflow\n\n"
            "def build():\n"
            "    return _po_workflow(ttl_seconds=60, flaky_failures=0)\n",
            encoding="utf-8")
        proc = _cli(["--workflow", "fastwf:build", "decide",
                     "--request-id", "apr-nope", "--decision", "approve",
                     "--by", "nitish"], base)
        check(proc.returncode == 1, f"exit code wrong: {proc.returncode}")
        check("no such request" in proc.stderr, f"stderr: {proc.stderr}")
