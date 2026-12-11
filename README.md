# Async Temporal Approval Gate

Human in the loop and durable workflows.

A durable workflow pauses a high stakes agent action, issuing a
$50,000 purchase order, until a human approves. It survives server
crashes while it waits. The gate times out instead of hanging:
no decision in N minutes escalates to a named human, and a second
expiry denies the run. Every step, approval, expiry, escalation, crash
and resume is written to an append-only accountability trail that
exports as a single file.

## What is new versus what is reused

- **Durable engine, agentic P1** (`agentic-projects/project-01-durable-
  agent-state-machine/`): the DAG workflow (`Workflow`, `Step`), atomic
  checkpointing (`CheckpointStore`, `new_state`), exponential-backoff
  retry delays (`Step.backoff_delay`). A SIGKILLed run resumes from
  the checkpoint in a fresh process.
- **Approval gate, agentic P8** (`agentic-projects/project-08-async-
  hitl-gate/`): approval requests and decisions (`ApprovalRequest`,
  `Decision`, `render_request` with secret redaction), the local inbox
  channel (`LocalInboxChannel`) and the Telegram adapter
  (`TelegramChannel`). The Telegram adapter is real: it takes a
  transport and a chat id supplied at runtime and performs no network
  I/O itself.
- **Event log, autonomous #6** (`autonomous-projects/project-06-
  deterministic-rollback-engine/`): the append-only, fsynced JSONL
  ledger (`rollback.atomic.Ledger`) and the atomic JSON write
  (`atomic_write_json`). The trail is built on that log.

New in this project:

- **The composition.** A P1 durable workflow with a P8 gate inside it,
  so a crash before, during or after the gate still resumes correctly.
- **Timeout plus escalation to a named human.** Approve, deny, or
  escalate after N minutes (the gate TTL), with the escalation routed
  to a named human on a different channel. One escalation per gate
  step; a second expiry denies. P8 on its own escalates with a
  follow-up request but does not route it to a named human; that
  routing is the new piece.
- **The accountability trail** (`approval_gate/trail.py`). Every step,
  approval, expiry, escalation, crash and resume, in order, with a
  SHA-256 hash chain over #6's event log, verification that detects
  alteration or deletion, and export as a single JSON file. An anchor
  record (`trail_anchor.json`, event count plus last hash, written
  atomically on every append) pins the trail, so deleting the last
  event is detected too; a hash chain alone cannot see truncation.
- **Mock Slack and mock Teams channels** (`approval_gate/channels.py`).
  File-based stand-ins, exactly as in autonomous #4. No Slack or
  Teams workspace is connected and no Slack or Teams API is called.
  Every file a mock writes carries a mock marker and a MOCK banner.

## What this is not

- **There is no Temporal.io here.** Temporal is not on the box: no
  temporal binary, no Temporal server, and standing one up would need
  Postgres plus the server itself. The durable engine is agentic P1,
  which already does DAG workflows, atomic checkpointing and crash
  recovery. No Temporal claim is made anywhere in this project.
- **The Slack and Teams legs are mocks.** They record what would have
  been sent, as files in an outbox. They prove routing and labelling,
  not delivery to a real workspace.
- **The Telegram adapter is exercised against a fake transport only.**
  Wiring it to a real bot (transport, chat id, token at runtime) is a
  separate, human-gated step. It is deliberately not done here.
- **The trail is not a legal opinion.** Legal accountability here
  means the record is complete, ordered and exportable. It does not
  prove a human read the evidence before approving.

## How it works

```
run() --► draft_po, validate_po (flaky: fails once, retried with backoff)
         │
         ▼ gate on issue_po
      PAUSED --► state serialised to checkpoint.json (P1 atomic write)
         │       ApprovalRequest created (P8) and routed to mock Slack
         │       trail: gate_requested, run_paused
         │
    check() polls the channels
         │
         ├── approve ──► gate_approved, resume from checkpoint,
         │               issue_po executes, record_po, run_completed
         ├── deny ─────► gate_denied, run_stopped; status denied
         └── expired ──► gate_expired, then:
                         escalate: follow-up request to the NAMED human
                         on mock Teams, fresh TTL, run stays paused
                         second expiry: denied, reason "expired"
```

A crash (SIGKILL) mid-step leaves the step `running` in the
checkpoint. `resume()` in a fresh process records `crash_detected` in
the trail, re-executes the interrupted step, and never re-runs a
step that already succeeded.

Per-run layout:

```
runs/<run_id>/
    checkpoint.json   # full workflow state (P1 atomic writes)
    trail.jsonl       # append-only, hash-chained accountability trail
    trail_anchor.json # anchor: event count + last hash (truncation tripwire)
    po_record.json    # step artifact (demo)
mock-slack/           # MOCK Slack outbox: requests/ + decisions/
mock-teams/           # MOCK Teams outbox: requests/ + decisions/
```

## Run the demo

```bash
python demo/demo.py
```

Four scenarios, all observed live, transcript in `demo/evidence.txt`:

1. **approve** - pause, approve on mock Slack, run completes.
2. **deny** - pause, deny, run stops; the PO is never issued.
3. **timeout, then escalate** - no decision in a 2s TTL, the gate
   escalates to Priya Sharma, Finance Director, on mock Teams; she
   approves; the run completes.
4. **crash, then resume** - the run is SIGKILLed during `issue_po`,
   a fresh process resumes it from the checkpoint, and the run
   completes. The trail is exported as a single file to
   `demo/exports/s4-crash-trail.json`.

Or by hand with the CLI:

```bash
python -m approval_gate --base-dir runs/demo run --run-id demo1
python -m approval_gate --base-dir runs/demo decide --request-id <id> --decision approve --by nitish --reason "looks good"
python -m approval_gate --base-dir runs/demo check --run-id demo1
python -m approval_gate --base-dir runs/demo trail --run-id demo1
python -m approval_gate --base-dir runs/demo export --run-id demo1 --out demo1-trail.json
```

Channels: `--channel mock-slack|mock-teams|inbox`,
`--escalation-channel mock-slack|mock-teams|inbox`,
`--escalate-to "Priya Sharma, Finance Director"`.

## Run the tests

```bash
python -m unittest discover -s tests -v
```

The frozen eval is `EVAL.md` (v2: 100 cases, 70 dev / 30 holdout).
The executable cases live in `eval/cases.py` and run with:

```bash
python3 eval/run_eval.py
```

It lists the v1 checks (T1-T16: approve, deny, timeout escalating
to a named human, escalated approval, second expiry denying, late
decisions not reviving a denied run, SIGKILL crash and resume before
and after the gate, retry with backoff, retry exhaustion, trail chain
verification, tamper detection (alter and delete), single-file
export, labelled mocks with no network imports, the Telegram adapter
on a fake transport, and a checkpoint that is never torn JSON after
a kill), extended to 100 cases covering TTL boundaries,
`max_escalations` 0 and 2, per-request decision polling (one run's
check no longer consumes another run's decision), trail truncation
via the anchor record, crash during the post-gate step, the CLI end
to end, and the demo. The freeze record is `eval/FROZEN.md`.

## Layout

```
approval_gate/
    __init__.py     # public API
    _deps.py        # locates and imports P1, P8, #6 (reuse, not copies)
    errors.py       # ApprovalGateError, UnknownRunError, ...
    trail.py        # hash-chained accountability trail on #6's ledger
    channels.py     # mock Slack, mock Teams, escalation router, Telegram
    workflow.py     # GatePolicy, GateSpec, GatedWorkflow (P1 DAG + gate)
    runner.py       # ApprovalGateRunner: run / check / resume / export
    cli.py          # run / check / resume / decide / status / trail / export
demo/
    po_pipeline.py  # $50,000 PO workflow (synthetic figures)
    demo.py         # 4-scenario driver
    evidence.txt    # transcript of the last verified demo run
    exports/        # exported trail from the crash scenario
tests/
    helpers.py          # fake clock, fake Telegram transport, fixtures
    test_composition.py # approve, deny, retry, resume in a fresh runner
    test_gate.py        # timeout, escalation, second expiry, late decisions
    test_trail.py       # hash chain, tamper detection, export
    test_channels.py    # mock labels, no-network scan, Telegram adapter
    test_crash_resume.py # real SIGKILL tests (subprocess)
    _crash_target.py    # worker spawned by the SIGKILL tests
eval/
    cases.py            # frozen eval v2: 100 cases (70 dev / 30 holdout)
    run_eval.py         # frozen eval runner, writes eval/runs/results-*.json
    FROZEN.md           # freeze record: hashes, measured numbers, official run
    v1/EVAL.md          # v1 prose eval, archived
EVAL.md
```

## Measured numbers

See `demo/evidence.txt` for the last verified demo run, and
`eval/FROZEN.md` for the frozen eval v2 numbers. The numbers that
matter are in the tests: retry backoff follows P1's formula exactly,
the gate resolves within two TTL windows at most, and the trail
verifies with zero problems after a SIGKILL and resume. The frozen
eval is 100/100 (70 dev, 30 holdout) with the unit suite 32/32.
