# EVAL.md - Async Temporal Approval Gate

Frozen eval case for the async temporal approval gate. Written before any
gate code. Thresholds agreed in writing here; code is built to them, not
the other way round.

The scenario is a high-stakes agent action: issuing a $50,000 purchase
order (PO). The workflow is draft PO, validate PO, approval gate, issue
PO, record PO. All fixtures are synthetic. No real money, no real vendor,
no real approver.

## What is reused, what is new (frozen for the eval)

Reused, not rebuilt, and exercised by these tests through the real code:

- Agentic P1 durable agent state machine (`dasm`): DAG workflows
  (`Workflow`, `Step`), atomic checkpointing (`CheckpointStore`,
  `new_state`), exponential-backoff retry delays (`Step.backoff_delay`).
- Agentic P8 async HITL gate (`hitl`): approval requests and decisions
  (`ApprovalRequest`, `Decision`, `render_request`), the local inbox
  channel and the Telegram adapter (`LocalInboxChannel`,
  `TelegramChannel`).
- Autonomous #6 deterministic rollback engine (`rollback.atomic`):
  append-only, fsynced JSONL event log (`Ledger`), the pattern the
  accountability trail is built on.

New in this project, and what the eval grades:

- The composition: a P1 durable workflow with a P8 gate inside it, so a
  crash before, during or after the gate still resumes correctly.
- Timeout plus escalation to a named human: approve, deny, or escalate
  after N minutes (N is the gate TTL), with the escalation routed to a
  named human on a different channel. One escalation per gate step; a
  second expiry denies. The gate never hangs.
- The accountability trail: every step, approval, expiry, escalation,
  crash and resume in order, append-only with a SHA-256 hash chain, and
  exportable as a single file.
- Mock Slack and mock Teams channels, labelled as mocks.

## Frozen test list

### T1. Approve path (tests/test_composition.py)

Run the PO workflow, pause at the gate, approve as a named human, resume
to completion. Pass when: status is completed; every step ran; the gated
step executed only after the approval; pre-gate step results are reused
on resume, not re-executed (step call counts prove it).

### T2. Deny path (tests/test_composition.py)

Run, pause, deny with a reason. Pass when: status is denied; the denied
reason is recorded; the gated step and all later steps never execute.

### T3. Timeout escalates to a named human (tests/test_gate.py)

Gate TTL 60 seconds, fake clock. No decision before expiry. Pass when:
after one `check()` past the TTL the run is still paused; a follow-up
request exists on the escalation channel (not the primary channel); the
follow-up names the escalation approver (`escalated_to`) in its details
and rendered text; the trail holds `gate_expired` then `gate_escalated`
in order, with the named human on the escalation event.

### T4. Escalated approval completes the run (tests/test_gate.py)

As T3, then the named escalation approver approves the follow-up
request. Pass when: status is completed; the gated step executed;
the trail holds `gate_approved` with `by` equal to the escalation
approver.

### T5. Second expiry denies, no hang (tests/test_gate.py)

Gate TTL 60 seconds, fake clock, escalation policy on. No decision on
the first request or on the follow-up. Pass when: after the second
expiry the status is denied with reason "expired"; the run is final;
a later `check()` is a no-op. The gate never waits forever: at most
two TTL windows elapse before a final state.

### T6. Late decision does not revive a denied run (tests/test_gate.py)

As T5, then a decision file for the expired request arrives late.
Pass when: status stays denied; the gated step never executes.

### T7. Crash mid-step, SIGKILL, resume (tests/test_crash_resume.py)

Real subprocess test, as in P1's demo. A slow step is running when the
process is SIGKILLed. A fresh process resumes the same run. Pass when:
the run completes; steps that succeeded before the crash executed
exactly once; the interrupted step executed twice (interrupted, then
re-run); the checkpoint file parses as valid JSON after the kill;
the trail holds a `crash_detected` event naming the interrupted step,
ordered before the resume events.

### T8. Crash before the gate resumes into the gate (tests/test_crash_resume.py)

SIGKILL while a pre-gate step is running, resume, then approve.
Pass when: the run completes after approval; no step result is lost;
the trail order is run_started, crash_detected, gate_requested,
gate_approved, run_completed (with step events interleaved in order).

### T9. Retry with backoff, then success (tests/test_composition.py)

A flaky step fails once, then succeeds; backoff delay follows P1's
formula (`base * factor^(attempt-1)`, capped at `max_delay`). Pass
when: the step succeeds on attempt 2; the trail holds `step_failed`
then `step_retried` then `step_succeeded` in order; the measured
delay between attempts is within 50 percent of the formula value.

### T10. Retry exhaustion fails the run (tests/test_composition.py)

A step fails on every attempt with max_attempts 2. Pass when: status
is failed; the step ran exactly 2 times; later steps never execute;
the trail holds `run_failed` naming the step.

### T11. Trail hash chain verifies (tests/test_trail.py)

A run with steps, a gate approval and a resume. Pass when: `verify()`
reports valid with zero problems; every event has a strictly
increasing sequence number; every event except the first carries the
previous event's hash.

### T12. Tampered trail is detected (tests/test_trail.py)

Take a verified trail, alter one event's field in place, and separately
delete one middle event. Pass when: verification fails in both cases
and names the bad sequence number.

### T13. Trail export is a single file (tests/test_trail.py)

Export a run's trail. Pass when: one file is produced; it parses as
JSON; it contains every trail event in order; it records the chain
verification result; re-exporting the same run produces identical
event content.

### T14. Mock channels are labelled mocks (tests/test_channels.py)

Pass when: every file a mock Slack or mock Teams channel writes
carries a mock marker (payload field plus banner text); the mock
channels round-trip a request and a decision through files; no
message leaves the box (source scan: no `socket`, `http.client`,
`urllib`, or `requests` import anywhere in the `approval_gate`
package).

### T15. Telegram adapter is the real P8 adapter (tests/test_channels.py)

Reuse P8's `TelegramChannel` against a fake transport. Pass when: an
approval renders and is sent through the transport with Approve and
Deny buttons carrying the request id; a callback tap returns a
Decision with the right request id and verdict; the transport
received exactly one send per request.

### T16. Checkpoint atomicity under kill (tests/test_crash_resume.py)

Part of T7's run. Pass when: after the SIGKILL the checkpoint file is
either the pre-kill or the post-step version, never torn JSON, and
`load()` succeeds without repair.

## Pass thresholds

| Check | Threshold |
|---|---|
| Total tests | at least 30, all passing |
| T1 approve path | pass |
| T2 deny path | pass |
| T3 timeout escalates to named human | pass |
| T4 escalated approval completes | pass |
| T5 second expiry denies | pass |
| T6 late decision does not revive | pass |
| T7 crash SIGKILL resume | pass |
| T8 crash before gate | pass |
| T9 retry backoff | pass |
| T10 retry exhaustion | pass |
| T11 trail chain verifies | pass |
| T12 tamper detected (alter and delete) | pass |
| T13 single-file export | pass |
| T14 mocks labelled, no network imports | pass |
| T15 Telegram adapter via fake transport | pass |
| T16 checkpoint never torn | pass |
| Demo runs end to end | 4 scenarios, evidence.txt written |
| Unslop review of README | PASS (0 findings) |

## What this eval does not prove

- There is no Temporal.io here. The durable engine is agentic P1, and
  the eval proves P1's checkpointing and resume behaviour in this
  composition, not Temporal semantics.
- The Slack and Teams legs are file-based mocks. The eval proves the
  mock routing and labelling, not delivery to a real Slack or Teams
  workspace. No Slack or Teams workspace is connected.
- The Telegram adapter is exercised against a fake transport only.
  Wiring it to a real bot (transport, chat id, token at runtime) is a
  separate, human-gated step and is not covered here.
- The trail is append-only with a hash chain, which detects tampering
  after the fact. It is not a legal opinion, and it does not prove
  that a human read the evidence before approving. Legal
  accountability here means the record is complete, ordered and
  exportable, nothing more.
- Timings in the demo are measured on this box, with short TTLs
  chosen so the demo finishes in about a minute. Production TTLs
  (minutes, not seconds) use the same code path and the same fake
  clock tests, but the wall-clock demo does not prove minute-scale
  behaviour.
