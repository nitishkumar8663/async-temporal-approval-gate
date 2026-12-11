"""Errors for the async temporal approval gate."""

from __future__ import annotations


class ApprovalGateError(Exception):
    """Base error for this package."""


class UnknownRunError(ApprovalGateError):
    """No such run in the runs directory."""


class UnknownRequestError(ApprovalGateError):
    """No such approval request."""


class TrailVerifyError(ApprovalGateError):
    """The accountability trail failed verification."""
