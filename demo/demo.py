"""Demo driver: four scenarios, all observed live, transcript in evidence.txt.

1. approve: pause at the gate, approve on mock Slack, run completes.
2. deny: pause, deny, run stops; the PO is never issued.
3. timeout then escalate: no decision in a 2s TTL, the gate escalates
   to the named human (Priya Sharma, Finance Director) on mock Teams,
   she approves, the run completes.
4. crash then resume: the run is SIGKILLed mid-step (during issue_po),
   a fresh process resumes it from the checkpoint, and the run
   completes. The trail is exported as a single file.

Run from the project root: python demo/demo.py
"""

from __future__ import annotations

import json
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from approval_gate.channels import EscalationRouter, MockSlackChannel, MockTeamsChannel  # noqa: E402
from approval_gate.runner import ApprovalGateRunner  # noqa: E402
from demo.po_pipeline import build_workflow  # noqa: E402

DEMO_DIR = PROJECT_ROOT / "demo" / "workspace"
EVIDENCE = PROJECT_ROOT / "demo" / "evidence.txt"
ESCALATE_TO = "Priya Sharma, Finance Director"

LINES: list[str] = []


def log(line: str = ""):
    print(line)
    LINES.append(line)


def fresh_workspace():
    if DEMO_DIR.exists():
        shutil.rmtree(DEMO_DIR)
    DEMO_DIR.mkdir(parents=True)


def make_runner(ttl_seconds: int, run_dir_name: str):
    base = DEMO_DIR / run_dir_name
    base.mkdir(parents=True, exist_ok=True)
    primary = MockSlackChannel(base / "mock-slack")
    escalation = MockTeamsChannel(base / "mock-teams")
    router = EscalationRouter(primary, escalation, ESCALATE_TO)
    workflow = build_workflow(ttl_seconds=ttl_seconds, slow_seconds=6)
    runner = ApprovalGateRunner(workflow, base / "runs", router)
    return runner, primary, escalation, base


def checkpoint_attempts(base: Path, run_id: str) -> dict:
    state = json.loads((base / "runs" / run_id / "checkpoint.json").read_text())
    return {name: step["attempts"] for name, step in state["steps"].items()}


def scenario_approve():
    log("Scenario 1: approve")
    runner, primary, _esc, base = make_runner(ttl_seconds=300, run_dir_name="s1")
    out = runner.run("s1-approve")
    log(f"  run: {out.status} ({out.note})")
    assert out.status == "paused"
    req_id = out.pending_request_id
    primary.decide(req_id, "approve", by="nitish", reason="budget approved")
    out = runner.check("s1-approve")
    log(f"  after approval: {out.status} ({out.note})")
    assert out.status == "completed"
    log(f"  step attempts: {checkpoint_attempts(base, 's1-approve')}")
    log(f"  trail events: {len(runner.trail_events('s1-approve'))}")
    log("  PASS: PO issued after approval, pre-gate steps ran once each.")
    log("")


def scenario_deny():
    log("Scenario 2: deny")
    runner, primary, _esc, base = make_runner(ttl_seconds=300, run_dir_name="s2")
    out = runner.run("s2-deny")
    assert out.status == "paused"
    primary.decide(out.pending_request_id, "deny", by="nitish",
                   reason="over budget this quarter")
    out = runner.check("s2-deny")
    log(f"  after denial: {out.status} ({out.note})")
    assert out.status == "denied"
    state = json.loads((base / "runs" / "s2-deny" / "checkpoint.json").read_text())
    assert state["steps"]["issue_po"]["status"] == "pending"
    assert state["steps"]["record_po"]["status"] == "pending"
    log("  PASS: run denied; issue_po and record_po never executed.")
    log("")


def scenario_crash_resume():
    log("Scenario 4: crash mid-step (SIGKILL), then resume")
    base = DEMO_DIR / "s4"
    base.mkdir(parents=True, exist_ok=True)
    env = {"PYTHONPATH": str(PROJECT_ROOT), "PATH": "/usr/bin:/bin"}
    common = [sys.executable, "-m", "approval_gate", "--base-dir", str(base),
              "--channel", "mock-slack", "--escalation-channel", "mock-teams",
              "--escalate-to", ESCALATE_TO]
    proc = subprocess.run(common + ["run", "--run-id", "s4-crash"],
                          capture_output=True, text=True, cwd=PROJECT_ROOT, env=env)
    log(f"  start: {proc.stdout.strip()}")
    assert "paused" in proc.stdout
    slack = MockSlackChannel(base / "mock-slack")
    pending = json.loads((base / "runs" / "s4-crash" / "checkpoint.json").read_text())
    req_id = pending["pending_request_id"]
    slack.decide(req_id, "approve", by="nitish", reason="go ahead")
    proc = subprocess.Popen(common + ["check", "--run-id", "s4-crash"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, cwd=PROJECT_ROOT, env=env)
    killed = False
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        state_path = base / "runs" / "s4-crash" / "checkpoint.json"
        if state_path.exists():
            try:
                state = json.loads(state_path.read_text())
            except json.JSONDecodeError:
                time.sleep(0.2)
                continue
            if state["steps"]["issue_po"]["status"] == "running":
                proc.send_signal(signal.SIGKILL)
                killed = True
                break
        time.sleep(0.2)
    assert killed, "issue_po never reached running state"
    proc.wait()
    log(f"  SIGKILLed during issue_po (exit {proc.returncode}).")
    state = json.loads((base / "runs" / "s4-crash" / "checkpoint.json").read_text())
    assert state["steps"]["issue_po"]["status"] == "running"
    log("  checkpoint parses after the kill; issue_po left running.")
    primary = MockSlackChannel(base / "mock-slack")
    escalation = MockTeamsChannel(base / "mock-teams")
    router = EscalationRouter(primary, escalation, ESCALATE_TO)
    workflow = build_workflow(ttl_seconds=300, slow_seconds=6)
    runner = ApprovalGateRunner(workflow, base / "runs", router)
    out = runner.resume("s4-crash")
    log(f"  after resume in a fresh process: {out.status} ({out.note})")
    assert out.status == "completed"
    attempts = checkpoint_attempts(base, "s4-crash")
    log(f"  step attempts: {attempts}")
    assert attempts["draft_po"] == 1, "draft_po must run exactly once"
    assert attempts["issue_po"] == 2, "issue_po runs twice: interrupted, then re-run"
    assert attempts["record_po"] == 1
    events = runner.trail_events("s4-crash")
    kinds = [e["event"] for e in events]
    assert "crash_detected" in kinds
    assert kinds.index("crash_detected") < kinds.index("run_completed")
    ok, problems = runner.verify_trail("s4-crash")
    assert ok, f"trail failed verification: {problems}"
    export_path = PROJECT_ROOT / "demo" / "exports" / "s4-crash-trail.json"
    runner.export_trail("s4-crash", export_path)
    exported = json.loads(export_path.read_text())
    assert exported["event_count"] == len(events) and exported["chain_valid"]
    log(f"  trail events: {len(events)}; chain valid: {ok}.")
    log(f"  exported trail as a single file: {export_path.name} "
        f"({exported['event_count']} events).")
    log("  PASS: crash survived, resume completed, trail complete and exportable.")
    log("")


def main():
    fresh_workspace()
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    log("Async Temporal Approval Gate - demo")
    log(f"Started: {started} UTC")
    log("Workflow: draft_po -> validate_po -> issue_po (GATED) -> record_po")
    log("PO: PO-2026-1042, $50,000, Acme Office Supplies Ltd (synthetic).")
    log("Primary channel: mock Slack. Escalation channel: mock Teams.")
    log(f"Escalation approver: {ESCALATE_TO}.")
    log("")
    scenario_approve()
    scenario_deny()
    scenario_timeout_escalate()
    scenario_crash_resume()
    (PROJECT_ROOT / "demo" / "exports").mkdir(exist_ok=True)
    EVIDENCE.write_text("\n".join(LINES), encoding="utf-8")
    log(f"Evidence written to demo/evidence.txt")


def scenario_timeout_escalate():
    log("Scenario 3: timeout, then escalate to a named human")
    runner, primary, escalation, base = make_runner(ttl_seconds=2, run_dir_name="s3")
    out = runner.run("s3-escalate")
    assert out.status == "paused"
    first_req = out.pending_request_id
    log(f"  first request {first_req} on mock Slack; nobody decides.")
    time.sleep(3)
    out = runner.check("s3-escalate")
    log(f"  after TTL expiry: {out.status} ({out.note})")
    assert out.status == "paused"
    assert out.pending_request_id != first_req, "escalation must issue a new request"
    follow = json.loads(
        (base / "mock-teams" / "requests" / f"{out.pending_request_id}.json").read_text())
    assert follow["mock"] is True
    assert follow["request"]["details"]["escalated_to"] == ESCALATE_TO
    assert ESCALATE_TO in follow["rendered"]["text"]
    log(f"  escalated request {out.pending_request_id} on mock Teams, "
        f"addressed to {ESCALATE_TO}.")
    escalation.decide(out.pending_request_id, "approve", by="Priya Sharma",
                      reason="approved on escalation")
    out = runner.check("s3-escalate")
    log(f"  after escalated approval: {out.status} ({out.note})")
    assert out.status == "completed"
    events = runner.trail_events("s3-escalate")
    kinds = [e["event"] for e in events]
    assert kinds.index("gate_expired") < kinds.index("gate_escalated")
    esc_event = [e for e in events if e["event"] == "gate_escalated"][0]
    assert esc_event["escalated_to"] == ESCALATE_TO
    log("  PASS: gate timed out, escalated to the named human, completed on approval.")
    log("")


if __name__ == "__main__":
    main()
