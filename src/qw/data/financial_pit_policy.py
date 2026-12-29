"""Neutral financial PIT report_type policy shared by adapters and canonical store."""

from __future__ import annotations

from typing import Any

# Deterministic query order used by Tushare financial endpoint capabilities.
SUPPORTED_FINANCIAL_REPORT_TYPES: tuple[str, ...] = ("1", "4", "5")

# Canonical PK collision precedence: merged 4 > original 1 > pre-adjustment 5.
FINANCIAL_REPORT_TYPE_PRIORITY: dict[str, int] = {"4": 3, "1": 2, "5": 1}


def prefer_incoming_financial_report_type(incoming: Any, existing: Any) -> bool:
    """Return True only when ``incoming`` strictly outranks ``existing``.

    Unknown or missing report types have priority 0 and never outrank a known
    type. Equal priority returns False so callers retain their existing
    equal-priority merge/revision semantics.
    """
    return FINANCIAL_REPORT_TYPE_PRIORITY.get(str(incoming), 0) > (
        FINANCIAL_REPORT_TYPE_PRIORITY.get(str(existing), 0)
    )
