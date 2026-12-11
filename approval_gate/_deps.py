"""Resolve the reused sibling projects and import them.

The durable engine (agentic P1), the approval gate (agentic P8) and the
event log (autonomous #6) are reused by importing their real modules,
not by copying them. This module locates them relative to this project
in the Spark layout:

    spark/agentic-projects/project-01-durable-agent-state-machine  (dasm)
    spark/agentic-projects/project-08-async-hitl-gate              (hitl)
    spark/autonomous-projects/project-06-deterministic-rollback-engine (rollback)

Environment overrides (all optional): DASM_DIR, HITL_DIR, ROLLBACK_DIR.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path


class DependencyError(RuntimeError):
    """A reused sibling project cannot be found."""


def _spark_root() -> Path:
    # approval_gate/_deps.py -> approval_gate -> project dir
    # -> fde-projects -> spark
    return Path(__file__).resolve().parents[3]


def _project_dir(env_name: str, default: Path) -> Path:
    override = os.environ.get(env_name)
    if override:
        return Path(override)
    return default


def _ensure_on_path(directory: Path, label: str) -> Path:
    if not (directory / "__init__.py").exists() and not directory.is_dir():
        raise DependencyError(
            f"{label} not found at {directory}; set the matching env override "
            f"or place this project under spark/fde-projects/"
        )
    text = str(directory)
    if text not in sys.path:
        sys.path.insert(0, text)
    return directory


def dasm_dir() -> Path:
    return _project_dir(
        "DASM_DIR",
        _spark_root() / "agentic-projects" / "project-01-durable-agent-state-machine",
    )


def hitl_dir() -> Path:
    return _project_dir(
        "HITL_DIR",
        _spark_root() / "agentic-projects" / "project-08-async-hitl-gate",
    )


def rollback_dir() -> Path:
    return _project_dir(
        "ROLLBACK_DIR",
        _spark_root()
        / "autonomous-projects"
        / "project-06-deterministic-rollback-engine",
    )


def import_dasm():
    """Import agentic P1 (dasm). Raises DependencyError if not found."""
    _ensure_on_path(dasm_dir(), "agentic P1 (dasm)")
    try:
        import dasm  # noqa: PLC0415 - path is fixed up just above

        return dasm
    except ImportError as exc:
        raise DependencyError(f"could not import dasm from {dasm_dir()}: {exc}") from exc


def import_hitl():
    """Import agentic P8 (hitl). Raises DependencyError if not found."""
    _ensure_on_path(hitl_dir(), "agentic P8 (hitl)")
    try:
        import hitl  # noqa: PLC0415 - path is fixed up just above

        return hitl
    except ImportError as exc:
        raise DependencyError(f"could not import hitl from {hitl_dir()}: {exc}") from exc


def import_rollback_atomic():
    """Import autonomous #6's atomic ledger. Raises DependencyError if not found."""
    _ensure_on_path(rollback_dir(), "autonomous #6 (rollback)")
    try:
        from rollback import atomic  # noqa: PLC0415 - path is fixed up just above

        return atomic
    except ImportError as exc:
        raise DependencyError(
            f"could not import rollback.atomic from {rollback_dir()}: {exc}"
        ) from exc
