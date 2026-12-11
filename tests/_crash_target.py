"""Worker for the SIGKILL crash tests. Run as a subprocess:

    python tests/_crash_target.py <mode> <base_dir> <run_id> <slow_step> <slow_seconds>

Modes: run, check, resume. The slow step sleeps so the parent test can
SIGKILL the process mid-step. The parent then resumes in-process with
a fast workflow (slow_seconds=0), which re-executes only the
interrupted step.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from approval_gate.channels import EscalationRouter, MockSlackChannel, MockTeamsChannel  # noqa: E402
from approval_gate.runner import ApprovalGateRunner  # noqa: E402
from tests.helpers import ESCALATE_TO, build_crash_workflow  # noqa: E402


def main():
    mode, base_dir, run_id, slow_step, slow_seconds = sys.argv[1:6]
    base = Path(base_dir)
    primary = MockSlackChannel(base / "mock-slack")
    escalation = MockTeamsChannel(base / "mock-teams")
    router = EscalationRouter(primary, escalation, ESCALATE_TO)
    workflow = build_crash_workflow(slow_step, float(slow_seconds))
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
