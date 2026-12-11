"""The accountability trail.

Built on autonomous #6's append-only, fsynced JSONL event log
(``rollback.atomic.Ledger``): one event per line, fsynced per event, so
a SIGKILL leaves either the old or the new record, never a torn one.
On top of that pattern this trail adds a SHA-256 hash chain: every
event carries the previous event's hash, so any alteration, deletion
or reordering is detected by verification.

One trail per run, at ``runs/<run_id>/trail.jsonl``. The trail is the
record of who did what, when, on which evidence: every step, every
approval, every expiry, every escalation, every crash and every
resume, in order. Export writes the whole trail as a single JSON file.

A hash chain alone cannot detect truncation: deleting the last event
leaves a shorter trail that still chains cleanly. So every append
also writes an anchor record, ``trail_anchor.json``, pinning the
event count and the last event's hash (atomic write, same pattern as
the export). Verification checks the anchor prefix: the first N
anchored events must still end with the anchored hash. A SIGKILL
between the ledger append and the anchor write leaves the anchor one
event behind; that lag is tolerated, because the anchored prefix
still matches. An anchor that no longer matches is never
overwritten: the tripwire stays in place.

Legal accountability here means the record is complete, ordered and
exportable. It is not a legal opinion, and it does not prove a human
read the evidence before approving.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from ._deps import import_rollback_atomic


def _canonical(event: dict) -> bytes:
    return json.dumps(event, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _event_hash(event: dict) -> str:
    return hashlib.sha256(_canonical(event)).hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class AccountabilityTrail:
    """Hash-chained, append-only trail for one run."""

    def __init__(self, run_dir: str | Path):
        self.run_dir = Path(run_dir)
        self.path = self.run_dir / "trail.jsonl"
        self.anchor_path = self.run_dir / "trail_anchor.json"
        atomic = import_rollback_atomic()
        self._ledger = atomic.Ledger(str(self.path))
        self._last_hash = "0" * 64
        self._seq = 0
        if self.path.exists():
            for event in self.events():
                self._seq = event["seq"]
                self._last_hash = event["hash"]
        self._anchor = self._load_anchor()
        self._anchor_intact = self._trail_matches_anchor()

    def _load_anchor(self) -> dict | None:
        if not self.anchor_path.exists():
            return None
        try:
            return json.loads(self.anchor_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return {"events": -1, "last_hash": ""}

    def _trail_matches_anchor(self) -> bool:
        """Does the loaded trail still match the anchor record?"""
        events = self.events()
        if not events:
            return self._anchor is None or self._anchor.get("events", 0) == 0
        if self._anchor is None:
            return False
        n = self._anchor.get("events", 0)
        return (0 < n <= len(events)
                and events[n - 1].get("hash") == self._anchor.get("last_hash"))

    def append(self, event_type: str, **fields) -> dict:
        """Append one event. Returns the event dict, with seq and hash."""
        self._seq += 1
        event = {
            "seq": self._seq,
            "ts": utc_now(),
            "event": event_type,
            "prev_hash": self._last_hash,
            **fields,
        }
        event["hash"] = _event_hash(event)
        self._last_hash = event["hash"]
        self._ledger.append(event_type, **{k: v for k, v in event.items() if k != "event"})
        if self._anchor_intact:
            atomic = import_rollback_atomic()
            atomic.atomic_write_json(str(self.anchor_path), {
                "events": self._seq,
                "last_hash": self._last_hash,
            })
        return event

    def events(self) -> list[dict]:
        if not self.path.exists():
            return []
        out = []
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        return out

    def verify(self) -> tuple[bool, list[str]]:
        """Recompute the chain. Returns (ok, problems)."""
        events = self.events()
        problems: list[str] = []
        prev_hash = "0" * 64
        expected_seq = 1
        for event in events:
            seq = event.get("seq")
            if seq != expected_seq:
                problems.append(
                    f"bad sequence at position {expected_seq}: found seq {seq}"
                )
                return False, problems
            if event.get("prev_hash") != prev_hash:
                problems.append(
                    f"hash chain broken at seq {seq}: prev_hash does not match seq {seq - 1}"
                )
                return False, problems
            claimed = event.get("hash")
            check = {k: v for k, v in event.items() if k != "hash"}
            if _event_hash(check) != claimed:
                problems.append(f"event altered at seq {seq}: hash mismatch")
                return False, problems
            prev_hash = claimed
            expected_seq += 1
        if not events:
            return True, problems
        anchor = self._load_anchor()
        if anchor is None:
            problems.append(
                f"trail has {len(events)} events but no anchor record")
            return False, problems
        n = anchor.get("events", 0)
        if n > len(events):
            problems.append(
                f"trail truncated: anchor records {n} events, "
                f"found {len(events)}")
            return False, problems
        if n <= 0 or events[n - 1].get("hash") != anchor.get("last_hash"):
            problems.append(
                f"anchor mismatch at event {n}: the anchored prefix "
                f"does not match the anchor record")
            return False, problems
        return True, problems

    def export(self, path: str | Path, run_id: str, workflow: str) -> Path:
        """Write the whole trail as a single JSON file. Returns its path."""
        events = self.events()
        ok, problems = self.verify()
        payload = {
            "run_id": run_id,
            "workflow": workflow,
            "exported_at": utc_now(),
            "event_count": len(events),
            "chain_valid": ok,
            "verification_problems": problems,
            "events": events,
        }
        path = Path(path)
        atomic = import_rollback_atomic()
        atomic.atomic_write_json(str(path), payload)
        return path
