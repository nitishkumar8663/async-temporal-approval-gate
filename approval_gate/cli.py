"""CLI for the async temporal approval gate.

Commands: run, check, resume, decide, status, trail, export.
The demo PO workflow is the default workflow; ``--workflow`` names a
``module:function`` that returns a GatedWorkflow.

Channels: inbox (P8 local inbox, offline), mock-slack, mock-teams.
The Telegram adapter is wired at runtime through the library API, not
through this CLI, because it needs a transport and a chat id supplied
by the caller.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ._deps import import_hitl
from .channels import EscalationRouter, MockSlackChannel, MockTeamsChannel
from .runner import ApprovalGateRunner


def _load_workflow(spec: str):
    module_name, _, func_name = spec.partition(":")
    if not func_name:
        raise ValueError("--workflow must be module:function")
    sys.path.insert(0, str(Path.cwd()))
    import importlib

    module = importlib.import_module(module_name)
    return getattr(module, func_name)()


def _build_router(args):
    inbox_base = Path(args.base_dir)
    primary_name = args.channel
    if primary_name == "inbox":
        hitl = import_hitl()
        primary = hitl.LocalInboxChannel(inbox_base / "inbox")
    elif primary_name == "mock-slack":
        primary = MockSlackChannel(inbox_base / "mock-slack")
    elif primary_name == "mock-teams":
        primary = MockTeamsChannel(inbox_base / "mock-teams")
    else:
        raise ValueError(f"unknown channel {primary_name!r}")
    if args.escalation_channel == "mock-slack":
        escalation = MockSlackChannel(inbox_base / "mock-slack")
    elif args.escalation_channel == "mock-teams":
        escalation = MockTeamsChannel(inbox_base / "mock-teams")
    elif args.escalation_channel == "inbox":
        hitl = import_hitl()
        escalation = hitl.LocalInboxChannel(inbox_base / "inbox")
    else:
        raise ValueError(f"unknown escalation channel {args.escalation_channel!r}")
    return EscalationRouter(primary, escalation, args.escalate_to)


def _runner(args):
    workflow = _load_workflow(args.workflow)
    router = _build_router(args)
    return ApprovalGateRunner(workflow, Path(args.base_dir) / "runs", router)


def _cmd_run(args):
    outcome = _runner(args).run(args.run_id)
    print(f"{outcome.status}: {outcome.note}")
    if outcome.pending_request_id:
        print(f"pending request: {outcome.pending_request_id}")
    return 0


def _cmd_check(args):
    outcome = _runner(args).check(args.run_id)
    print(f"{outcome.status}: {outcome.note}")
    if outcome.pending_request_id:
        print(f"pending request: {outcome.pending_request_id}")
    return 0


def _cmd_resume(args):
    outcome = _runner(args).resume(args.run_id)
    print(f"{outcome.status}: {outcome.note}")
    if outcome.pending_request_id:
        print(f"pending request: {outcome.pending_request_id}")
    return 0


def _cmd_decide(args):
    router = _build_router(args)
    for channel in (router.primary_channel, router.escalation_channel):
        try:
            dec = channel.decide(args.request_id, args.decision, args.by,
                                 args.reason)
        except Exception:  # noqa: BLE001 - try the next channel
            continue
        print(f"recorded {dec.decision} on {dec.request_id} by {dec.by}")
        return 0
    print(f"no such request: {args.request_id}", file=sys.stderr)
    return 1


def _cmd_status(args):
    print(json.dumps(_runner(args).status(args.run_id), indent=2, sort_keys=True))
    return 0


def _cmd_trail(args):
    runner = _runner(args)
    events = runner.trail_events(args.run_id)
    ok, problems = runner.verify_trail(args.run_id)
    for event in events:
        print(f"{event['seq']:>3} {event['ts']} {event['event']:<16} "
              f"{json.dumps({k: v for k, v in event.items() if k not in ('seq', 'ts', 'event', 'hash', 'prev_hash')}, sort_keys=True)}")
    print(f"chain valid: {ok}" + ("" if ok else f"; problems: {problems}"))
    return 0 if ok else 1


def _cmd_export(args):
    path = _runner(args).export_trail(args.run_id, args.out)
    print(f"exported trail to {path}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="approval_gate",
        description="Durable PO workflow with a human approval gate.",
    )
    parser.add_argument("--base-dir", default=".",
                        help="base dir holding runs/ and channel outboxes")
    parser.add_argument("--workflow", default="demo.po_pipeline:build_workflow",
                        help="workflow as module:function")
    parser.add_argument("--channel", default="mock-slack",
                        choices=["inbox", "mock-slack", "mock-teams"],
                        help="primary approval channel")
    parser.add_argument("--escalation-channel", default="mock-teams",
                        choices=["inbox", "mock-slack", "mock-teams"],
                        help="channel the escalation goes to")
    parser.add_argument("--escalate-to", default="Priya Sharma, Finance Director",
                        help="named human escalations go to")
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="start a run")
    p_run.add_argument("--run-id", default=None)
    p_run.set_defaults(func=_cmd_run)

    p_check = sub.add_parser("check", help="poll channels and advance a paused run")
    p_check.add_argument("--run-id", required=True)
    p_check.set_defaults(func=_cmd_check)

    p_resume = sub.add_parser("resume", help="resume a run after a crash")
    p_resume.add_argument("--run-id", required=True)
    p_resume.set_defaults(func=_cmd_resume)

    p_decide = sub.add_parser("decide", help="record a human decision")
    p_decide.add_argument("--request-id", required=True)
    p_decide.add_argument("--decision", required=True, choices=["approve", "deny"])
    p_decide.add_argument("--by", required=True)
    p_decide.add_argument("--reason", default="")
    p_decide.set_defaults(func=_cmd_decide)

    p_status = sub.add_parser("status", help="show run status")
    p_status.add_argument("--run-id", required=True)
    p_status.set_defaults(func=_cmd_status)

    p_trail = sub.add_parser("trail", help="show the accountability trail")
    p_trail.add_argument("--run-id", required=True)
    p_trail.set_defaults(func=_cmd_trail)

    p_export = sub.add_parser("export", help="export the trail as one JSON file")
    p_export.add_argument("--run-id", required=True)
    p_export.add_argument("--out", required=True)
    p_export.set_defaults(func=_cmd_export)

    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)
