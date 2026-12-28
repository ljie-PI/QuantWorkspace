"""Structured exception and frozen error codes (docs/plans/README.md §4.4)."""

from __future__ import annotations

from typing import Any, Final, Literal, get_args

ErrorCode = Literal[
    "CFG_INVALID",
    "SOURCE_UNSUPPORTED",
    "SOURCE_AUTH_FAILED",
    "SOURCE_RATE_LIMITED",
    "DATA_ADJ_SOURCE_MIXED",
    "DATA_QUALITY_BLOCKER",
    "DATA_SPOT_MISMATCH",
    "SIGNAL_CONTRACT_INVALID",
    "PIT_LABEL_NOT_MATURED",
    "OPT_UNCALIBRATED_SCORE",
    "OPT_INFEASIBLE",
    "RULE_NOT_FOUND",
    "RULE_AMBIGUOUS",
    "RULE_SELLABLE_INSUFFICIENT",
    "RULE_LOT_INVALID",
    "RULE_CASH_INSUFFICIENT",
    "REJECT_SUSPENDED",
    "REJECT_LIMIT_UP_OPEN",
    "REJECT_LIMIT_DOWN_OPEN",
    "LEDGER_ACCOUNTING_MISMATCH",
    "LIVE_KILL_SWITCH_ACTIVE",
    "LIVE_PRETRADE_BLOCKED",
    "LIVE_PACKAGE_DUPLICATE",
    "LIVE_PACKAGE_EXPIRED",
    "LIVE_PACKAGE_TAMPERED",
    "LIVE_RECONCILE_MISMATCH",
    "LIVE_PACKAGE_UNKNOWN",
]

# core
CFG_INVALID: Final[ErrorCode] = "CFG_INVALID"

# data/sources
SOURCE_UNSUPPORTED: Final[ErrorCode] = "SOURCE_UNSUPPORTED"
SOURCE_AUTH_FAILED: Final[ErrorCode] = "SOURCE_AUTH_FAILED"
SOURCE_RATE_LIMITED: Final[ErrorCode] = "SOURCE_RATE_LIMITED"

# data/store & data/quality
DATA_ADJ_SOURCE_MIXED: Final[ErrorCode] = "DATA_ADJ_SOURCE_MIXED"
DATA_QUALITY_BLOCKER: Final[ErrorCode] = "DATA_QUALITY_BLOCKER"
DATA_SPOT_MISMATCH: Final[ErrorCode] = "DATA_SPOT_MISMATCH"

# research
SIGNAL_CONTRACT_INVALID: Final[ErrorCode] = "SIGNAL_CONTRACT_INVALID"
PIT_LABEL_NOT_MATURED: Final[ErrorCode] = "PIT_LABEL_NOT_MATURED"

# portfolio
OPT_UNCALIBRATED_SCORE: Final[ErrorCode] = "OPT_UNCALIBRATED_SCORE"
OPT_INFEASIBLE: Final[ErrorCode] = "OPT_INFEASIBLE"

# backtest/rules
RULE_NOT_FOUND: Final[ErrorCode] = "RULE_NOT_FOUND"
RULE_AMBIGUOUS: Final[ErrorCode] = "RULE_AMBIGUOUS"
RULE_SELLABLE_INSUFFICIENT: Final[ErrorCode] = "RULE_SELLABLE_INSUFFICIENT"
RULE_LOT_INVALID: Final[ErrorCode] = "RULE_LOT_INVALID"
RULE_CASH_INSUFFICIENT: Final[ErrorCode] = "RULE_CASH_INSUFFICIENT"

# backtest/matcher & ledger
REJECT_SUSPENDED: Final[ErrorCode] = "REJECT_SUSPENDED"
REJECT_LIMIT_UP_OPEN: Final[ErrorCode] = "REJECT_LIMIT_UP_OPEN"
REJECT_LIMIT_DOWN_OPEN: Final[ErrorCode] = "REJECT_LIMIT_DOWN_OPEN"
LEDGER_ACCOUNTING_MISMATCH: Final[ErrorCode] = "LEDGER_ACCOUNTING_MISMATCH"

# live
LIVE_KILL_SWITCH_ACTIVE: Final[ErrorCode] = "LIVE_KILL_SWITCH_ACTIVE"
LIVE_PRETRADE_BLOCKED: Final[ErrorCode] = "LIVE_PRETRADE_BLOCKED"
LIVE_PACKAGE_DUPLICATE: Final[ErrorCode] = "LIVE_PACKAGE_DUPLICATE"
LIVE_PACKAGE_EXPIRED: Final[ErrorCode] = "LIVE_PACKAGE_EXPIRED"
LIVE_PACKAGE_TAMPERED: Final[ErrorCode] = "LIVE_PACKAGE_TAMPERED"
LIVE_RECONCILE_MISMATCH: Final[ErrorCode] = "LIVE_RECONCILE_MISMATCH"
LIVE_PACKAGE_UNKNOWN: Final[ErrorCode] = "LIVE_PACKAGE_UNKNOWN"

FROZEN_ERROR_CODES: Final[frozenset[str]] = frozenset(get_args(ErrorCode))


class QuantError(Exception):
    """Base structured error shared across all QuantWorkspace modules."""

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.code: ErrorCode = code
        self.message = message
        self.details: dict[str, Any] = dict(details) if details is not None else {}
        super().__init__(f"[{code}] {message}")


__all__ = [
    "CFG_INVALID",
    "DATA_ADJ_SOURCE_MIXED",
    "DATA_QUALITY_BLOCKER",
    "DATA_SPOT_MISMATCH",
    "ErrorCode",
    "FROZEN_ERROR_CODES",
    "LEDGER_ACCOUNTING_MISMATCH",
    "LIVE_KILL_SWITCH_ACTIVE",
    "LIVE_PACKAGE_DUPLICATE",
    "LIVE_PACKAGE_EXPIRED",
    "LIVE_PACKAGE_TAMPERED",
    "LIVE_PACKAGE_UNKNOWN",
    "LIVE_PRETRADE_BLOCKED",
    "LIVE_RECONCILE_MISMATCH",
    "OPT_INFEASIBLE",
    "OPT_UNCALIBRATED_SCORE",
    "PIT_LABEL_NOT_MATURED",
    "QuantError",
    "REJECT_LIMIT_DOWN_OPEN",
    "REJECT_LIMIT_UP_OPEN",
    "REJECT_SUSPENDED",
    "RULE_AMBIGUOUS",
    "RULE_CASH_INSUFFICIENT",
    "RULE_LOT_INVALID",
    "RULE_NOT_FOUND",
    "RULE_SELLABLE_INSUFFICIENT",
    "SIGNAL_CONTRACT_INVALID",
    "SOURCE_AUTH_FAILED",
    "SOURCE_RATE_LIMITED",
    "SOURCE_UNSUPPORTED",
]
