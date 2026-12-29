"""Neutral financial PIT policy helpers shared by adapters, store, QA, and exporters."""

from __future__ import annotations

import numbers
from pathlib import Path
from typing import Any

import pyarrow as pa

from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, ErrorCode, QuantError
from qw.data._pit_helpers import is_null

# Deterministic query order used by Tushare financial endpoint capabilities.
SUPPORTED_FINANCIAL_REPORT_TYPES: tuple[str, ...] = ("1", "4", "5")

# Canonical PK collision precedence: merged 4 > original 1 > pre-adjustment 5.
FINANCIAL_REPORT_TYPE_PRIORITY: dict[str, int] = {"4": 3, "1": 2, "5": 1}

# Canonical financial_pit update_flag domain (0=initial disclosure, 1=restatement).
VALID_FINANCIAL_UPDATE_FLAGS: frozenset[int] = frozenset({0, 1})
INVALID_FINANCIAL_UPDATE_FLAG_SQL: str = "update_flag IS NULL OR update_flag NOT IN (0, 1)"


def prefer_incoming_financial_report_type(incoming: Any, existing: Any) -> bool:
    """Return True only when ``incoming`` strictly outranks ``existing``.

    Unknown or missing report types have priority 0 and never outrank a known
    type. Equal priority returns False so callers retain their existing
    equal-priority merge/revision semantics.
    """
    return FINANCIAL_REPORT_TYPE_PRIORITY.get(str(incoming), 0) > (
        FINANCIAL_REPORT_TYPE_PRIORITY.get(str(existing), 0)
    )


def validate_financial_update_flag_scalar(
    value: Any,
    *,
    error_code: ErrorCode = CFG_INVALID,
    context: dict[str, Any] | None = None,
) -> int:
    """Strictly validate a scalar ``update_flag`` as exact integer ``0`` or ``1``.

    Rejects booleans, floats (including ``0.0`` / ``1.0``), strings, NULL/NA,
    and any integer outside ``{0, 1}`` with ``error_code``.
    """
    details: dict[str, Any] = dict(context) if context is not None else {}
    details["update_flag"] = repr(value)
    details["python_type"] = type(value).__name__

    if is_null(value) or isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise QuantError(
            code=error_code,
            message=(
                f"invalid financial_pit update_flag={value!r} "
                f"(type {type(value).__name__}): expected integer 0 or 1"
            ),
            details=details,
        )

    flag_int = int(value)
    if flag_int not in VALID_FINANCIAL_UPDATE_FLAGS:
        raise QuantError(
            code=error_code,
            message=f"invalid financial_pit update_flag={flag_int}: expected 0 or 1",
            details=details,
        )
    return flag_int


def validate_financial_update_flag_arrow_type(
    dtype: pa.DataType | None,
    *,
    path: Path | str,
    column: str = "update_flag",
) -> None:
    """Require physical Arrow integer type for canonical ``financial_pit.update_flag``.

    Rejects missing columns, floating-point types (even when values are ``1.0``),
    booleans, strings, decimals, and null-typed columns with ``DATA_QUALITY_BLOCKER``.
    """
    if dtype is None:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"canonical financial_pit Parquet {path} is missing column {column!r}",
            details={
                "path": str(path),
                "column": column,
                "arrow_type": "<missing>",
            },
        )
    if not pa.types.is_integer(dtype):
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"canonical financial_pit Parquet {path} has non-integer physical column "
                f"{column!r}: {dtype}"
            ),
            details={
                "path": str(path),
                "column": column,
                "arrow_type": str(dtype),
            },
        )

