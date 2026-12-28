"""Shared private PIT validation and coercion helpers for universe and adjust modules."""

from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any, Final

import pandas as pd

from qw.core.errors import CFG_INVALID, QuantError

RESUMPTION_TYPES: Final[frozenset[str]] = frozenset({"R", "RESUME", "RESUMED", "复牌"})


def validate_date(value: date, *, label: str) -> None:
    """Ensure ``value`` is a plain ``datetime.date`` (not ``datetime``)."""
    if not isinstance(value, date) or isinstance(value, datetime):
        raise QuantError(
            code=CFG_INVALID,
            message=f"{label} must be datetime.date, got {value!r}",
            details={label: repr(value)},
        )


def is_null(value: Any) -> bool:
    """Return True if ``value`` is ``None``, ``NaN``, ``pd.NA``, or ``pd.NaT``."""
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        flag = pd.isna(value)
        if isinstance(flag, bool):
            return flag
    except (TypeError, ValueError):
        pass
    return False


def coerce_optional_date(value: Any) -> date | None:
    """Coerce a cell value to ``datetime.date`` or ``None``."""
    if is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value).strip()[:10])


def to_finite_float(value: Any) -> float | None:
    """Coerce ``value`` to a finite ``float`` or return ``None``."""
    if is_null(value):
        return None
    try:
        fval = float(value)
    except (TypeError, ValueError):
        return None
    return fval if math.isfinite(fval) else None


def is_suspend_type(suspend_type: Any) -> bool:
    """Return True if ``suspend_type`` represents a suspension rather than resumption."""
    if is_null(suspend_type):
        return True
    text = str(suspend_type).strip().upper()
    if not text:
        return True
    return text not in RESUMPTION_TYPES


__all__ = [
    "RESUMPTION_TYPES",
    "coerce_optional_date",
    "is_null",
    "is_suspend_type",
    "to_finite_float",
    "validate_date",
]
