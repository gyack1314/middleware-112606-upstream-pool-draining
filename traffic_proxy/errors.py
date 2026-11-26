"""Traffic proxy domain errors."""


class ProxyError(Exception):
    """Base class for all explicit proxy contract violations."""


class NotFound(ProxyError):
    """Referenced entity does not exist (or has no durable correlation)."""


class Conflict(ProxyError):
    """Message conflicts with already recorded state."""


class IllegalBorrow(ProxyError):
    """Connection cannot legally serve the request."""


class QuotaExceeded(ProxyError):
    """No normal or replacement connection slot is available."""

    def __init__(self, message, *, report=None):
        super().__init__(message)
        self.report = report or {}


class InvalidRecord(ProxyError):
    """Input record is syntactically or semantically invalid."""


class RecoveryRequired(ProxyError):
    """Stream receipt is uncertain and must be reconciled before replay."""
