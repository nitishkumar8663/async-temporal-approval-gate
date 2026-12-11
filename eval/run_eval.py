"""Frozen eval runner: Async Temporal Approval Gate.

Runs the 100 frozen cases (70 dev / 30 holdout) from eval/cases.py
and writes the results JSON under eval/runs/. Exit code 0 only when
every case passes.

No model calls: the eval is pure local fixture code plus real
subprocess SIGKILL tests (D63-D66, H28) and the demo (D70). The
runner fails fast when the project layout is not as expected,
instead of silently passing cases.

Usage:
    python3 eval/run_eval.py [--out results.json] [--only D1 D2 ...]
"""

import argparse
import json
import os
import sys
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import cases  # noqa: E402

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNS_DIR = os.path.join(PROJECT_ROOT, "eval", "runs")

DEV = [f"D{i:02d}" for i in range(1, 71)]
HOLDOUT = [f"H{i:02d}" for i in range(1, 31)]
ALL = DEV + HOLDOUT


def _scrub(text):
    """Replace the absolute project path in a traceback with a
    relative one, so result files carry no home paths."""
    return text.replace(PROJECT_ROOT, ".")


def _run_one(name):
    fn = getattr(cases, name)
    started = time.monotonic()
    try:
        fn()
    except Exception:  # noqa: BLE001 - a case failure is a result, not a crash
        return {"case": name, "pass": False, "seconds": round(time.monotonic() - started, 3),
                "error": _scrub(traceback.format_exc())}
    return {"case": name, "pass": True, "seconds": round(time.monotonic() - started, 3),
            "error": ""}


def main():
    parser = argparse.ArgumentParser(description="Run the frozen eval v2.")
    parser.add_argument("--out", default=None,
                        help="results JSON path (default eval/runs/results-<ts>.json)")
    parser.add_argument("--only", nargs="*", default=None,
                        help="run only these cases, e.g. --only D01 H05")
    args = parser.parse_args()

    names = args.only if args.only else ALL
    for name in names:
        if not hasattr(cases, name):
            print(f"unknown case {name}", file=sys.stderr)
            return 2

    started = time.time()
    results = [_run_one(name) for name in names]
    elapsed = round(time.time() - started, 1)
    dev = [r for r in results if r["case"].startswith("D")]
    holdout = [r for r in results if r["case"].startswith("H")]
    dev_pass = sum(r["pass"] for r in dev)
    holdout_pass = sum(r["pass"] for r in holdout)
    total_pass = sum(r["pass"] for r in results)

    out_path = args.out or os.path.join(
        RUNS_DIR, f"results-{time.strftime('%Y-%m-%dT%H%M%SZ', time.gmtime())}.json")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    payload = {
        "eval": "async-temporal-approval-gate v2",
        "cases": len(results),
        "dev": f"{dev_pass}/{len(dev)}",
        "holdout": f"{holdout_pass}/{len(holdout)}",
        "passed": total_pass,
        "failed": len(results) - total_pass,
        "seconds": elapsed,
        "results": results,
    }
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, sort_keys=True)

    print(f"dev {dev_pass}/{len(dev)}  holdout {holdout_pass}/{len(holdout)}  "
          f"total {total_pass}/{len(results)}  in {elapsed}s")
    for r in results:
        if not r["pass"]:
            print(f"FAIL {r['case']}")
            print(r["error"])
    print(f"results: {out_path}")
    return 0 if total_pass == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
