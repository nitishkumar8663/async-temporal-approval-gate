# Freeze record

Version: v2
Frozen: 2026-12-10T07:38:36Z
Cases: 100 (70 dev / 30 holdout)
SHA-256: f45cf70814d109263ba6ae70468055557084f79ede25986fcaef6adf1e077a51
Files hashed: eval/cases.py, eval/run_eval.py, EVAL.md
Pass threshold: all 100 cases pass (70 dev, 30 holdout); no partial credit

## How the hash was computed

sha256sum over the concatenation of the three files in this order:
eval/cases.py, eval/run_eval.py, EVAL.md.

Per-file hashes at freeze time:
- eval/cases.py: dca6e8e4f364b392b7a89e259fca44eb112411ea957513c59075baf3a5bc6fdf
- eval/run_eval.py: 18d0e50e3f7bb99695515cd8163d09be1f91db6382efcda8bb53d1d7c0e819ff
- EVAL.md: 714c5f308502505fa88350633fffb431dd771611d99a919e66615273c3006dad

## Measured v2 numbers

Pre-freeze verification run, 10 Dec 2026:
`/tmp/p07-eval-dry3.json`: dev 70/70, holdout 30/30, 100/100,
in 32.4 seconds. No model calls anywhere in the run.

## Official frozen run

- File: eval/runs/results-2026-12-10T073908Z.json
- Dev 70/70, holdout 30/30, total 100/100.
- The run was taken after the freeze, on the frozen files; the hash
  was re-verified after the run and matches the value above.
- Unit suite re-run after the freeze: `python3 -m unittest
  discover -s tests`, Ran 32 tests, OK.

## Dry runs (before the freeze)

The first dry run (10 Dec 2026, `/tmp/p07-eval-dry1.json`) scored
39/100. The failures were eval-harness bugs, not library bugs:
after the first `import_dasm()` call, P8's `demo/` package shadowed
this project's `demo.po_pipeline` on `sys.path`, so every case using
the default workflow failed to import; and the crash worker passed
short step names (`validate`, `record`) to a builder expecting full
names (`validate_po`, `record_po`). Fixed by binding the real demo
package at the top of `eval/cases.py` and normalising step names in
the worker.

The second dry run (10 Dec 2026, `/tmp/p07-eval-dry2.json`) scored
96/100: dev 67/70, holdout 29/30. Three of the four failures were
two real library bugs plus one remaining case bug:

- D34 (cross-run decision loss): one run's `check()` polled all
  decisions from the shared outbox and consumed them, silently
  dropping another run's decision. Fixed with per-request polling:
  `MockChannel.poll_decision` and `EscalationRouter.poll_decision`,
  and the runner now polls for its own pending request only.
- D45 (trail truncation undetected): deleting the last trail event
  leaves a shorter trail that still chains cleanly, so the hash
  chain alone cannot see it. Fixed with the anchor record
  (`trail_anchor.json`, event count plus last hash, written
  atomically on every append) and a prefix check in `verify()`.
- D66/H28 (worker template `KeyError`): the worker script template
  used `str.format`, which choked on the dict literal's braces.
  Fixed by switching the template to plain token replacement.

The third dry run (10 Dec 2026, `/tmp/p07-eval-dry3.json`) scored
100/100 after those fixes, with the unit suite still 32/32.
