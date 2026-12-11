"""Demo workflow: a $50,000 purchase order with a human gate.

Steps (a P1 DAG):

    draft_po -> validate_po -> issue_po (GATED) -> record_po

``validate_po`` fails on its first attempt and succeeds on the second,
so the demo shows P1 retry with backoff. ``issue_po`` is slow, so a
crash can be staged mid-step. The gate pauses the run before
``issue_po`` executes: no PO is issued until a human approves.
All figures are synthetic. No real money, no real vendor.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from approval_gate._deps import import_dasm
from approval_gate.workflow import GatePolicy, GateSpec, GatedWorkflow

PO_NUMBER = "PO-2026-1042"
VENDOR = "Acme Office Supplies Ltd"
AMOUNT_USD = 50000


def _draft_po(ctx):
    po = {
        "po_number": PO_NUMBER,
        "vendor": VENDOR,
        "amount_usd": AMOUNT_USD,
        "items": [
            {"sku": "MON-27-4K", "qty": 40, "unit_usd": 650},
            {"sku": "CHR-ERG-02", "qty": 40, "unit_usd": 600},
        ],
        "requested_by": "ops-agent",
    }
    return po


def _validate_po(ctx):
    if ctx["attempt"] == 1:
        raise RuntimeError("vendor credit check timed out; retrying")
    po = ctx["results"]["draft_po"]
    total = sum(item["qty"] * item["unit_usd"] for item in po["items"])
    if total != po["amount_usd"]:
        raise ValueError(f"line total {total} does not match PO amount")
    return {"valid": True, "checks": ["amount reconciled", "vendor on file"],
            "line_total_usd": total}


def _issue_po(ctx):
    slow_seconds = ctx.get("slow_seconds", 10)
    deadline = time.monotonic() + slow_seconds
    while time.monotonic() < deadline:
        time.sleep(0.5)
    po = ctx["results"]["draft_po"]
    return {"issued": True, "po_number": po["po_number"],
            "vendor": po["vendor"], "amount_usd": po["amount_usd"]}


def _record_po(ctx):
    run_dir = Path(ctx["run_dir"])
    record = {
        "po_number": ctx["results"]["draft_po"]["po_number"],
        "issued": ctx["results"]["issue_po"],
        "validation": ctx["results"]["validate_po"],
    }
    (run_dir / "po_record.json").write_text(
        json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
    return {"record": "po_record.json", "po_number": record["po_number"]}


def build_workflow(ttl_seconds: int = 900, on_expiry: str = "escalate",
                   escalate_to: str = "Priya Sharma, Finance Director",
                   slow_seconds: int = 10):
    """Build the PO workflow. TTL and slowness are parameters so the
    demo can use short windows and the tests can use a fake clock."""
    dasm = import_dasm()
    Step = dasm.Step

    def issue(ctx):
        ctx = dict(ctx)
        ctx["slow_seconds"] = slow_seconds
        return _issue_po(ctx)

    steps = [
        Step("draft_po", _draft_po),
        Step("validate_po", _validate_po, depends_on=("draft_po",),
             max_attempts=3, base_delay=0.1, backoff_factor=2.0, max_delay=1.0),
        Step("issue_po", issue, depends_on=("validate_po",)),
        Step("record_po", _record_po, depends_on=("issue_po",)),
    ]
    gates = {
        "issue_po": GateSpec(
            action=f"Issue {PO_NUMBER} for ${AMOUNT_USD:,} to {VENDOR}",
            risk="critical",
            details={"po_number": PO_NUMBER, "vendor": VENDOR,
                     "amount_usd": AMOUNT_USD, "requested_by": "ops-agent"},
            policy=GatePolicy(ttl_seconds=ttl_seconds, on_expiry=on_expiry,
                              escalate_to=escalate_to, max_escalations=1),
        )
    }
    return GatedWorkflow("po-approval", steps, gates)
