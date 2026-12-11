# EVAL.md - Async Temporal Approval Gate

Frozen eval case. Written before any gate code. Thresholds agreed in
writing here; code is built to them, not the other way round.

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

## Frozen eval v2 (100 cases, 70 dev / 30 holdout)

The v1 sets below are carried into v2 as executable dev cases, and
extended to 100 cases. The executable cases live in `eval/cases.py`
and run with `python3 eval/run_eval.py`. The freeze record is
`eval/FROZEN.md`. The v1 prose eval is archived at `eval/v1/EVAL.md`.

### Case map

| Block | Dev cases | Holdout cases |
|---|---|---|
| Gate timeout and escalation | D01-D20 | H01-H07, H09-H10 |
| Composition and retry | D21-D35 | H11-H16, H23, H29 |
| Trail | D36-D50 | H17-H19, H24-H25 |
| Channels | D51-D62 | H08, H20-H22, H26-H27 |
| Crash and resume | D63-D67 | H28 |
| CLI and demo | D68-D70 | H30 |

Gate v2 adds: expiry exactly at the TTL boundary, a decision filed
exactly at the boundary winning over expiry, `max_escalations` 0
(first expiry denies) and 2 (two escalations, third expiry denies),
exactly one escalation per gate step, a fresh TTL on the follow-up
request, a decision on the superseded first request being ignored,
an escalated deny, and a bare `GateSpec` failing fast when its policy
escalates with no named human.

Composition v2 adds: the P1 backoff formula at attempts 1-5 with the
cap, `max_attempts` 1 failing with no retry event, a step failing
twice then succeeding with delays 0.1 and 0.2, result flow from draft
to validate to issue to record, a workflow with no gates running
straight through, a gate on a later step, a gate on an unknown step
rejected, two independent runs, and `status()` reporting steps, the
pending request and the denied reason.

Trail v2 adds: tampering with the first and the last event, deleting
the first and the last event, swapping two middle events, export of a
tampered trail recording `chain_valid` false, a fresh trail instance
continuing the chain, and full-run trail ordering. A trail anchor
(`trail_anchor.json`, event count plus last hash, written atomically
on every append) pins the trail, so deleting the last event is
detected; see the behaviour notes.

Channels v2 adds: deciding an unknown request raising, a malformed
decision file ignored on poll, the consumed marker stopping a second
poll, the router needing a named human, router send versus
send_escalated, and router poll deduping one request id across both
channels. Polling is per-request: one run's `check()` no longer
consumes other runs' decisions.

Crash v2 adds: crash during `record_po` (post-gate), and resume on a
paused run with no crash appending no crash event.

CLI v2 adds: run, status, decide, check end to end through
`python -m approval_gate`, trail printing the chain verdict, and
export writing a valid single file. Demo v2 adds: D70 runs
`demo/demo.py` fresh and checks all four scenarios pass in
`demo/evidence.txt` and the crash export is valid.

### Behaviour notes (verified, not assumed)

- Expiry is decided when `check()` runs: `is_expired` is true when now
  is at or past `expires_at` (D12). A decision filed at that same
  moment still wins, because decisions are polled before expiry is
  applied (D13).
- The mock channels share one outbox per channel for every run.
  `check()` polls for its own pending request only
  (`poll_decision`); a decision for another run is left alone until
  that run checks (D34, H29). Channels without a per-request poll
  (P8's inbox and Telegram adapters) fall back to polling all
  decisions and filtering, which still consumes the others.
- The anchor pins the trail prefix: the first N anchored events must
  still end with the anchored hash. A SIGKILL between the ledger
  append and the anchor write leaves the anchor one event behind;
  that lag is tolerated, because the anchored prefix still matches.
  An anchor that no longer matches is never overwritten, so the
  tripwire survives later appends. The anchor detects truncation and
  replacement of the last event; it does not stop an attacker who can
  rewrite both the trail and the anchor consistently.
- Secret redaction happens at request creation (`ApprovalRequest.
  create`): credential-looking detail keys are `[redacted]` before
  the request is stored or rendered; non-secret details pass through
  (H27).
- The demo workflow's `validate_po` fails once, then succeeds; the
  retry delay is P1's formula, base 0.1, factor 2, capped at 1.0.
- No model calls anywhere in this eval. Full run takes about 35
  seconds on the Spark, most of it the demo (D70) and the subprocess
  SIGKILL tests.

### Pass thresholds (v2)

| Check | Threshold |
|---|---|
| Dev D01-D70 | 70 of 70 |
| Holdout H01-H30 | 30 of 30 |
| Full suite | 100 of 100, 0 failures, 0 errors |
| Unit suite (`python3 -m unittest discover -s tests`) | 32 of 32 |
| Demo (`python3 demo/demo.py`) | 4 scenarios, evidence.txt written |
| Unslop review of the project | PASS (0 findings) |

## Frozen sets (v1)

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
and names the bad sequence number. In v2 the anchor also detects
deleting the last event (truncation), which the hash chain alone
cannot see.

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

## Pass thresholds (v1, superseded by v2 above)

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
- The anchor detects truncation and replacement of the last event by
  a party that edits the trail file only. It does not stop an
  attacker who can rewrite the trail and the anchor consistently,
  and it is not a substitute for storing the trail somewhere the
  writer cannot rewrite.
- Timings in the demo are measured on this box, with short TTLs
  chosen so the demo finishes in about a minute. Production TTLs
  (minutes, not seconds) use the same code path and the same fake
  clock tests, but the wall-clock demo does not prove minute-scale
  behaviour.
