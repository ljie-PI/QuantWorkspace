"""Pure quality evidence policy, scope, projection, and sequence validation helpers.

This module intentionally does NOT import or construct ``DataStore``, open
``qw.duckdb``, or execute publish/export gates so both data and viz layers can
share identical evidence semantics without circular dependencies or side effects.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Collection
from typing import Final

import pyarrow as pa

from qw.core.config import QualityThresholdsConfig, SourcesConfig
from qw.core.errors import CFG_INVALID, DATA_QUALITY_BLOCKER, ErrorCode, QuantError
from qw.core.models import (
    FINANCIAL_PIT_POLICY_FINGERPRINT_RE,
    INT64_MAX,
    MARKET_POLICY_FINGERPRINT_RE,
    QualityScope,
)

__all__ = [
    "FINANCIAL_PIT_LAYER1_POLICY_FINGERPRINT",
    "INT64_MAX",
    "MARKET_LAYER1_POLICY_PREFIX",
    "QUALITY_LOG_COLUMNS",
    "QualityScope",
    "normalize_quality_scope",
    "policy_fingerprint",
    "quality_log_projection_sql",
    "quality_scope_sql",
    "validate_data_generation_column",
    "validate_evidence_seq",
    "validate_policy_fingerprint",
    "validate_policy_fingerprint_column",
    "validate_quality_log_evidence_columns",
]

MARKET_LAYER1_POLICY_PREFIX: Final[str] = "market-layer1-v2:"
FINANCIAL_PIT_LAYER1_POLICY_FINGERPRINT: Final[str] = "financial-pit-layer1-v1"

QUALITY_LOG_COLUMNS: Final[tuple[str, ...]] = (
    "trade_date",
    "layer",
    "scope",
    "status",
    "blocker_count",
    "warning_count",
    "checked_at",
    "available_at",
    "availability_basis",
    "report_uri",
    "data_generation",
    "policy_fingerprint",
    "evidence_seq",
)

# Exact Python str.isspace() Unicode character set expressed in DuckDB SQL so
# DuckDB trim() matches Python str.strip() character-for-character (including
# ASCII space, \t, \r, \n, and all Unicode whitespace code points).
_PYTHON_WHITESPACE_CODEPOINTS: Final[tuple[int, ...]] = tuple(
    cp for cp in range(0x110000) if chr(cp).isspace()
)
_DUCKDB_WHITESPACE_SQL: Final[str] = " || ".join(
    f"chr({cp})" for cp in _PYTHON_WHITESPACE_CODEPOINTS
)


def _canonical_finite_float_hex(value: object, *, field_name: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise QuantError(
            code=CFG_INVALID,
            message=f"quality threshold {field_name!r} must be a finite number, got {value!r}",
            details={"field": field_name, "value": repr(value)},
        )
    fval = float(value)
    if not math.isfinite(fval):
        raise QuantError(
            code=CFG_INVALID,
            message=f"quality threshold {field_name!r} must be finite, got {value!r}",
            details={"field": field_name, "value": repr(value)},
        )
    if fval == 0.0:
        fval = 0.0
    return fval.hex()


def policy_fingerprint(
    scope: QualityScope,
    sources_config: SourcesConfig | None = None,
    *,
    identity_scope: dict[str, str | int] | None = None,
) -> str:
    """Compute the deterministic Layer 1 quality policy fingerprint for ``scope``."""
    if scope == "financial_pit":
        if identity_scope is not None:
            scope_digest = hashlib.sha256(
                json.dumps(identity_scope, sort_keys=True).encode("utf-8")
            ).hexdigest()
            return f"{FINANCIAL_PIT_LAYER1_POLICY_FINGERPRINT}:{scope_digest}"
        return FINANCIAL_PIT_LAYER1_POLICY_FINGERPRINT
    if scope != "market":
        raise QuantError(
            code=CFG_INVALID,
            message=f"unsupported quality scope for policy_fingerprint: {scope!r}",
            details={"scope": repr(scope)},
        )

    thresholds = (
        sources_config.quality if sources_config is not None else QualityThresholdsConfig()
    )
    payload: dict[str, object] = {
        "adj_ratio_rel_tol": _canonical_finite_float_hex(
            thresholds.adj_ratio_rel_tol,
            field_name="adj_ratio_rel_tol",
        ),
        "coverage_drop_threshold": _canonical_finite_float_hex(
            thresholds.coverage_drop_threshold,
            field_name="coverage_drop_threshold",
        ),
    }
    if identity_scope is not None:
        payload["identity_scope"] = identity_scope
    canonical_json = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
        ensure_ascii=True,
    )
    digest = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return f"{MARKET_LAYER1_POLICY_PREFIX}{digest}"


def normalize_quality_scope(value: str | None) -> str:
    """Trim leading/trailing Python ``str.isspace()`` chars; empty/NULL -> ``'market'``.

    Unknown non-empty scope strings are preserved (never silently coerced to ``'market'``).
    """
    if value is None:
        return "market"
    stripped = value.strip()
    return stripped if stripped else "market"


def quality_scope_sql(column_sql: str | None) -> str:
    """Return a DuckDB SQL expression equivalent to :func:`normalize_quality_scope`.

    ``column_sql`` must be trusted SQL (never raw user input). ``None`` represents a
    missing ``scope`` column in a legacy Parquet file.
    """
    if column_sql is None:
        return "CAST('market' AS VARCHAR)"
    return (
        f"COALESCE(NULLIF(trim(CAST({column_sql} AS VARCHAR), "
        f"{_DUCKDB_WHITESPACE_SQL}), ''), 'market')"
    )


def quality_log_projection_sql(
    relation_sql: str,
    column_names: Collection[str],
    *,
    row_number_sql: str,
) -> str:
    """Build a complete DuckDB ``SELECT`` projecting the frozen 13 ``quality_log`` columns.

    ``relation_sql`` and ``row_number_sql`` (0-based physical row number) must be
    trusted SQL supplied by callers. This helper only projects columns; callers MUST
    run :func:`validate_evidence_seq` on the native Arrow table before querying.
    """
    cols = set(column_names)
    scope_expr = quality_scope_sql("scope" if "scope" in cols else None)
    report_uri_expr = (
        "CAST(report_uri AS VARCHAR) AS report_uri"
        if "report_uri" in cols
        else "CAST(NULL AS VARCHAR) AS report_uri"
    )
    data_gen_expr = (
        "CAST(data_generation AS BIGINT) AS data_generation"
        if "data_generation" in cols
        else "CAST(NULL AS BIGINT) AS data_generation"
    )
    policy_fp_expr = (
        "CAST(policy_fingerprint AS VARCHAR) AS policy_fingerprint"
        if "policy_fingerprint" in cols
        else "CAST(NULL AS VARCHAR) AS policy_fingerprint"
    )
    seq_expr = (
        "CAST(evidence_seq AS BIGINT) AS evidence_seq"
        if "evidence_seq" in cols
        else f"CAST(({row_number_sql}) + 1 AS BIGINT) AS evidence_seq"
    )

    select_list = ", ".join(
        [
            "trade_date",
            "layer",
            f"{scope_expr} AS scope",
            "status",
            "blocker_count",
            "warning_count",
            "checked_at",
            "available_at",
            "availability_basis",
            report_uri_expr,
            data_gen_expr,
            policy_fp_expr,
            seq_expr,
        ]
    )
    return f"SELECT {select_list} FROM {relation_sql}"


def validate_evidence_seq(table: pa.Table) -> None:
    """Validate ``evidence_seq`` across an entire native Arrow ``quality_log`` table.

    Legacy files where ``evidence_seq`` is completely absent are valid. When present,
    the column must be a physical integer type whose values are all non-NULL, strictly
    positive, losslessly representable as signed int64, and unique across the file.
    """
    if "evidence_seq" not in table.column_names:
        return

    col = table.column("evidence_seq")
    dtype = col.type
    if not pa.types.is_integer(dtype):
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"quality_log.evidence_seq must be a physical integer column, "
                f"got Arrow type {dtype}"
            ),
            details={"column": "evidence_seq", "arrow_type": str(dtype)},
        )

    if col.null_count > 0:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"quality_log.evidence_seq contains {col.null_count} NULL value(s)",
            details={"column": "evidence_seq", "null_count": int(col.null_count)},
        )

    seen: set[int] = set()
    for row_idx, val in enumerate(col.to_pylist()):
        if val is None or isinstance(val, bool) or not isinstance(val, int):
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"quality_log.evidence_seq has non-integer value at row {row_idx}",
                details={"column": "evidence_seq", "row_index": row_idx, "value": repr(val)},
            )
        if val <= 0:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"quality_log.evidence_seq must be strictly positive, "
                    f"got {val} at row {row_idx}"
                ),
                details={"column": "evidence_seq", "row_index": row_idx, "value": val},
            )
        if val > INT64_MAX:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"quality_log.evidence_seq exceeds signed int64 range: "
                    f"{val} at row {row_idx}"
                ),
                details={"column": "evidence_seq", "row_index": row_idx, "value": val},
            )
        if val in seen:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"quality_log.evidence_seq contains duplicate value {val}",
                details={"column": "evidence_seq", "row_index": row_idx, "value": val},
            )
        seen.add(val)


def validate_policy_fingerprint(
    scope: str,
    value: str | None,
    *,
    error_code: ErrorCode = DATA_QUALITY_BLOCKER,
) -> str | None:
    """Validate that a non-NULL ``policy_fingerprint`` matches ``scope``'s versioned format."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise QuantError(
            code=error_code,
            message=f"policy_fingerprint must be a string or None, got {type(value).__name__}",
            details={"scope": scope, "policy_fingerprint": repr(value)},
        )
    if scope == "market":
        if MARKET_POLICY_FINGERPRINT_RE.match(value) is None:
            raise QuantError(
                code=error_code,
                message=f"invalid market policy_fingerprint format: {value!r}",
                details={"scope": scope, "policy_fingerprint": value},
            )
        return value
    if scope == "financial_pit":
        if FINANCIAL_PIT_POLICY_FINGERPRINT_RE.match(value) is None:
            raise QuantError(
                code=error_code,
                message=f"invalid financial_pit policy_fingerprint format: {value!r}",
                details={"scope": scope, "policy_fingerprint": value},
            )
        return value
    raise QuantError(
        code=error_code,
        message=f"policy_fingerprint is invalid for unknown quality scope {scope!r}",
        details={"scope": scope, "policy_fingerprint": value},
    )


def validate_data_generation_column(table: pa.Table) -> None:
    """Validate ``data_generation`` in a persisted ``quality_log`` Arrow table."""
    if "data_generation" not in table.column_names:
        return

    col = table.column("data_generation")
    dtype = col.type
    if pa.types.is_null(dtype):
        return
    if not pa.types.is_integer(dtype):
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"quality_log.data_generation must be a physical integer column, "
                f"got Arrow type {dtype}"
            ),
            details={"column": "data_generation", "arrow_type": str(dtype)},
        )

    for row_idx, val in enumerate(col.to_pylist()):
        if val is None:
            continue
        if isinstance(val, bool) or not isinstance(val, int) or val < 0 or val > INT64_MAX:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"quality_log.data_generation out of valid non-negative int64 range: "
                    f"{val!r} at row {row_idx}"
                ),
                details={"column": "data_generation", "row_index": row_idx, "value": repr(val)},
            )


def validate_policy_fingerprint_column(table: pa.Table) -> None:
    """Validate ``policy_fingerprint`` against normalized ``scope`` in a persisted table."""
    if "policy_fingerprint" not in table.column_names:
        return

    fp_col = table.column("policy_fingerprint")
    fp_type = fp_col.type
    if pa.types.is_null(fp_type):
        return
    if not (pa.types.is_string(fp_type) or pa.types.is_large_string(fp_type)):
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"quality_log.policy_fingerprint must be a string column, "
                f"got Arrow type {fp_type}"
            ),
            details={"column": "policy_fingerprint", "arrow_type": str(fp_type)},
        )

    if "scope" in table.column_names:
        scope_col = table.column("scope")
        scope_type = scope_col.type
        if not (
            pa.types.is_null(scope_type)
            or pa.types.is_string(scope_type)
            or pa.types.is_large_string(scope_type)
        ):
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"quality_log.scope must be a string column, got Arrow type {scope_type}",
                details={"column": "scope", "arrow_type": str(scope_type)},
            )
        scopes = [normalize_quality_scope(v) for v in scope_col.to_pylist()]
    else:
        scopes = ["market"] * table.num_rows

    for row_idx, (scope, fp) in enumerate(zip(scopes, fp_col.to_pylist(), strict=True)):
        if fp is None:
            continue
        try:
            validate_policy_fingerprint(scope, fp, error_code=DATA_QUALITY_BLOCKER)
        except QuantError as exc:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"{exc.message} (row {row_idx})",
                details={**exc.details, "row_index": row_idx},
            ) from exc


def validate_quality_log_evidence_columns(table: pa.Table) -> None:
    """Validate evidence-identity columns (evidence_seq, data_generation, policy_fingerprint)."""
    validate_evidence_seq(table)
    validate_data_generation_column(table)
    validate_policy_fingerprint_column(table)
