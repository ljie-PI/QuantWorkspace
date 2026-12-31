"""Shared private PIT validation, coercion, and suspension helpers."""

from __future__ import annotations

import math
import re
from datetime import date, datetime
from typing import Any, Final

import pandas as pd

from qw.core.errors import CFG_INVALID, QuantError

RESUMPTION_TYPES: Final[frozenset[str]] = frozenset({"R", "RESUME", "RESUMED", "复牌"})
_TIMING_TRANSLATION = str.maketrans("\uff1a~\uff5e\u301c\uff0d\uff0c", ":----,")
_INTERVAL_RE = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])-([01][0-9]|2[0-3]):([0-5][0-9])")
_OPEN_MINUTE = 9 * 60 + 30
_ACTIVE_SESSIONS = ((_OPEN_MINUTE, 11 * 60 + 30), (13 * 60, 15 * 60))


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


def normalize_suspend_timing(value: Any) -> str | None:
    if is_null(value):
        return None
    text = str(value).strip().translate(_TIMING_TRANSLATION)
    return re.sub(r"\s*([:,-])\s*", r"\1", text) or None


def _parse_suspend_intervals(suspend_timing: Any) -> list[tuple[int, int]] | None:
    """Return ordered minute ranges, or None for absent or invalid timing."""
    timing = normalize_suspend_timing(suspend_timing)
    if timing is None:
        return None
    intervals: list[tuple[int, int]] = []
    for interval in timing.split(","):
        match = _INTERVAL_RE.fullmatch(interval)
        if match is None:
            return None
        start_h, start_m, end_h, end_m = map(int, match.groups())
        start, end = start_h * 60 + start_m, end_h * 60 + end_m
        if start >= end:
            return None
        intervals.append((start, end))
    return sorted(intervals)


def _covers_full_day(intervals: list[tuple[int, int]]) -> bool:
    for session_start, session_end in _ACTIVE_SESSIONS:
        covered_until = session_start
        for start, end in intervals:
            if start > covered_until:
                return False
            covered_until = max(covered_until, end)
            if covered_until >= session_end:
                break
        else:
            return False
    return True


def is_full_day_suspended(suspend_type: Any, suspend_timing: Any = None) -> bool:
    """Treat absent or invalid timing on a suspension as a full-day halt."""
    if not is_suspend_type(suspend_type):
        return False
    intervals = _parse_suspend_intervals(suspend_timing)
    return intervals is None or _covers_full_day(intervals)


def is_open_suspended(suspend_type: Any, suspend_timing: Any = None) -> bool:
    """Return whether a suspension blocks the 09:30 open (fail closed)."""
    if not is_suspend_type(suspend_type):
        return False
    intervals = _parse_suspend_intervals(suspend_timing)
    return intervals is None or any(start <= _OPEN_MINUTE < end for start, end in intervals)


def is_intraday_suspended(suspend_type: Any, suspend_timing: Any = None) -> bool:
    """Return whether a suspension has valid timing that does not cover the full day."""
    if not is_suspend_type(suspend_type):
        return False
    intervals = _parse_suspend_intervals(suspend_timing)
    return intervals is not None and not _covers_full_day(intervals)


__all__ = [
    "RESUMPTION_TYPES",
    "coerce_optional_date",
    "is_full_day_suspended",
    "is_intraday_suspended",
    "is_null",
    "is_open_suspended",
    "is_suspend_type",
    "normalize_suspend_timing",
    "to_finite_float",
    "validate_date",
]
