"""Parquet/DuckDB layered data store, merge iron laws, and sync checkpoints (p1 §2.2, §2.4)."""

from __future__ import annotations

import logging
import math
import numbers
import re
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, get_args

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qw.core.config import SourcesConfig
from qw.core.errors import (
    CFG_INVALID,
    DATA_ADJ_SOURCE_MIXED,
    DATA_QUALITY_BLOCKER,
    QuantError,
)
from qw.core.models import INT64_MAX, QualityLayer, QualityLogRecord, QualityScope
from qw.data._canonical_io import (
    atomic_write_parquet,
    prepare_parquet_temp,
    publish_parquet_temp,
    store_workflow,
)
from qw.data._pit_helpers import validate_date
from qw.data._stock_identity import modern_scope, validate_modern_canonical
from qw.data.financial_pit_policy import (
    prefer_incoming_financial_report_type,
    validate_financial_update_flag_arrow_type,
    validate_financial_update_flag_scalar,
)
from qw.data.quality_evidence import (
    normalize_quality_scope,
    quality_log_projection_sql,
    validate_policy_fingerprint,
    validate_quality_log_evidence_columns,
)

logger = logging.getLogger(__name__)

CheckpointStatus = Literal["completed", "skipped", "failed"]

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_COMPACT_DATE_RE = re.compile(r"^[0-9]{8}$")
_YEAR_PARTITION_RE = re.compile(r"^year=([0-9]{4})$")
_DEFAULT_FORBID_CROSS_SOURCE_MIX_DATASETS: frozenset[str] = frozenset(
    {"adj_factor", "financial_pit"}
)
_VALID_QUALITY_SCOPES: frozenset[str] = frozenset(get_args(QualityScope))
_LAZY_VIEW_DATASETS: frozenset[str] = frozenset(
    {"canonical_generations", "financial_pit", "quality_log"}
)
_CANONICAL_GENERATION_REASON = "canonical_content_change"
_FINANCIAL_GENERATION_KEY = "__scope__"
_ISO_DATE_KEY_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
TRADED_DAILY_BAR_SQL = """
    volume_shares > 0 AND isfinite(turnover_cny) AND turnover_cny > 0
    AND isfinite(open) AND isfinite(high) AND isfinite(low) AND isfinite(close)
    AND low > 0 AND high >= GREATEST(open, close) AND low <= LEAST(open, close)
"""
_MARKET_OBSERVED_TRADE_DATE_DATASETS: tuple[str, ...] = (
    "daily",
    "adj_factor",
    "daily_basic",
    "index_daily",
    "stk_limit",
    "suspend",
)
_DAY_ONLY_MARKET_DATASETS: frozenset[str] = frozenset(
    {"daily_basic", "index_daily", "stk_limit", "suspend"}
)
_NO_GENERATION_DATASETS: frozenset[str] = frozenset({"namechange", "industry_map"})
_NON_WRITABLE_CANONICAL_DATASETS: frozenset[str] = frozenset(
    {"quality_log", "revisions_log", "canonical_generations"}
)
_SQL_COMMENT_OR_STRING_RE = re.compile(
    r"--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'",
    flags=re.DOTALL,
)


@dataclass(frozen=True)
class DatasetSpec:
    """Canonical Parquet schema and partitioning specification (p1 §2.2)."""

    name: str
    schema: pa.Schema
    key_columns: tuple[str, ...]
    partitioned_by_year: bool = False
    date_column: str | None = None
    instrument_column: str | None = "instrument_id"
    has_source: bool = True
    sort_columns: tuple[str, ...] = ()

    @property
    def columns(self) -> list[str]:
        return list(self.schema.names)


@dataclass(frozen=True)
class RevisionRecord:
    """Structured audit row written to ``canonical/revisions_log.parquet``."""

    logged_at: datetime
    dataset: str
    instrument_id: str
    trade_date: date | None
    field: str
    old_value: str | None
    new_value: str | None
    source: str


@dataclass(frozen=True)
class MergeResult:
    """Summary returned by canonical write/merge operations."""

    dataset: str
    source: str | None
    is_fallback: bool
    input_rows: int = 0
    inserted_rows: int = 0
    updated_rows: int = 0
    unchanged_rows: int = 0
    skipped_existing_rows: int = 0
    revisions_logged: int = 0
    partitions_written: list[Path] = field(default_factory=list)
    bumped_market_dates: tuple[date, ...] = ()
    financial_generation_changed: bool = False


@dataclass(frozen=True)
class _FileMergeOutcome:
    """Internal result of merging one canonical Parquet partition file."""

    inserted: int
    updated: int
    unchanged: int
    skipped_existing: int
    fallback_inserted: int
    fallback_sources: frozenset[str]
    revisions: list[RevisionRecord]
    wrote_file: bool


@dataclass(frozen=True)
class SyncCheckpoint:
    """Resumable backfill/sync checkpoint stored in ``qw.duckdb``."""

    dataset: str
    checkpoint_key: str
    status: CheckpointStatus
    source: str | None
    row_count: int
    updated_at: datetime
    note: str | None = None


CANONICAL_SPECS: dict[str, DatasetSpec] = {
    "trade_cal": DatasetSpec(
        name="trade_cal",
        schema=pa.schema(
            [
                ("exchange", pa.string()),
                ("trade_date", pa.date32()),
                ("is_open", pa.bool_()),
            ]
        ),
        key_columns=("exchange", "trade_date"),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column=None,
        has_source=False,
        sort_columns=("trade_date", "exchange"),
    ),
    "stock_basic": DatasetSpec(
        name="stock_basic",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("symbol", pa.string()),
                ("exchange", pa.string()),
                ("board", pa.string()),
                ("list_status", pa.string()),
                ("list_date", pa.date32()),
                ("delist_date", pa.date32()),
            ]
        ),
        key_columns=("instrument_id",),
        partitioned_by_year=False,
        date_column=None,
        instrument_column="instrument_id",
        has_source=False,
        sort_columns=("instrument_id",),
    ),
    "namechange": DatasetSpec(
        name="namechange",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("name", pa.string()),
                ("start_date", pa.date32()),
                ("end_date", pa.date32()),
                ("is_st", pa.bool_()),
            ]
        ),
        key_columns=("instrument_id", "start_date"),
        partitioned_by_year=False,
        date_column="start_date",
        instrument_column="instrument_id",
        has_source=False,
        sort_columns=("instrument_id", "start_date"),
    ),
    "daily": DatasetSpec(
        name="daily",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("open", pa.float64()),
                ("high", pa.float64()),
                ("low", pa.float64()),
                ("close", pa.float64()),
                ("pre_close", pa.float64()),
                ("volume_shares", pa.int64()),
                ("turnover_cny", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "adj_factor": DatasetSpec(
        name="adj_factor",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("adj_factor", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "daily_basic": DatasetSpec(
        name="daily_basic",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("turnover_rate", pa.float64()),
                ("circ_mv_cny", pa.float64()),
                ("total_mv_cny", pa.float64()),
                ("pe_ttm", pa.float64()),
                ("pb", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "stk_limit": DatasetSpec(
        name="stk_limit",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("up_limit", pa.float64()),
                ("down_limit", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "suspend": DatasetSpec(
        name="suspend",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("instrument_id", pa.string()),
                ("suspend_type", pa.string()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "trade_date"),
        partitioned_by_year=True,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("trade_date", "instrument_id"),
    ),
    "dividend": DatasetSpec(
        name="dividend",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("end_date", pa.date32()),
                ("ann_date", pa.date32()),
                ("record_date", pa.date32()),
                ("ex_date", pa.date32()),
                ("pay_date", pa.date32()),
                ("div_listdate", pa.date32()),
                ("cash_div_per_share", pa.float64()),
                ("bonus_ratio", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "end_date", "ex_date"),
        partitioned_by_year=False,
        date_column="ex_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("ex_date", "instrument_id", "end_date"),
    ),
    "index_daily": DatasetSpec(
        name="index_daily",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("index_id", pa.string()),
                ("open", pa.float64()),
                ("high", pa.float64()),
                ("low", pa.float64()),
                ("close", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("index_id", "trade_date"),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column="index_id",
        has_source=True,
        sort_columns=("trade_date", "index_id"),
    ),
    "industry_map": DatasetSpec(
        name="industry_map",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("industry_l1", pa.string()),
                ("effective_from", pa.date32()),
                ("effective_to", pa.date32()),
                ("pit_quality", pa.string()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "effective_from"),
        partitioned_by_year=False,
        date_column="effective_from",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("instrument_id", "effective_from"),
    ),
    "financial_pit": DatasetSpec(
        name="financial_pit",
        schema=pa.schema(
            [
                ("instrument_id", pa.string()),
                ("report_period_end", pa.date32()),
                ("report_period", pa.int32()),
                ("ann_date", pa.date32()),
                ("update_flag", pa.int8()),
                ("report_type", pa.string()),
                ("statement", pa.string()),
                ("field", pa.string()),
                ("metric_kind", pa.string()),
                ("value", pa.float64()),
                ("source", pa.string()),
            ]
        ),
        key_columns=("instrument_id", "field", "report_period", "ann_date", "update_flag"),
        partitioned_by_year=True,
        date_column="report_period_end",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=(
            "report_period_end",
            "instrument_id",
            "field",
            "report_period",
            "ann_date",
            "update_flag",
        ),
    ),
    "canonical_generations": DatasetSpec(
        name="canonical_generations",
        schema=pa.schema(
            [
                ("scope", pa.string()),
                ("key", pa.string()),
                ("generation", pa.int64()),
                ("updated_at", pa.timestamp("us", tz="UTC")),
                ("last_dataset", pa.string()),
                ("last_reason", pa.string()),
            ]
        ),
        key_columns=("scope", "key"),
        partitioned_by_year=False,
        date_column=None,
        instrument_column=None,
        has_source=False,
        sort_columns=("scope", "key"),
    ),
    "quality_log": DatasetSpec(
        name="quality_log",
        schema=pa.schema(
            [
                ("trade_date", pa.date32()),
                ("layer", pa.string()),
                ("scope", pa.string()),
                ("status", pa.string()),
                ("blocker_count", pa.int64()),
                ("warning_count", pa.int64()),
                ("checked_at", pa.timestamp("us", tz="UTC")),
                ("available_at", pa.timestamp("us", tz="UTC")),
                ("availability_basis", pa.string()),
                ("report_uri", pa.string()),
                ("data_generation", pa.int64()),
                ("policy_fingerprint", pa.string()),
                ("evidence_seq", pa.int64()),
            ]
        ),
        key_columns=(),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column=None,
        has_source=False,
        sort_columns=("trade_date", "checked_at", "evidence_seq"),
    ),
    "revisions_log": DatasetSpec(
        name="revisions_log",
        schema=pa.schema(
            [
                ("logged_at", pa.timestamp("us", tz="UTC")),
                ("dataset", pa.string()),
                ("instrument_id", pa.string()),
                ("trade_date", pa.date32()),
                ("field", pa.string()),
                ("old_value", pa.string()),
                ("new_value", pa.string()),
                ("source", pa.string()),
            ]
        ),
        key_columns=(),
        partitioned_by_year=False,
        date_column="trade_date",
        instrument_column="instrument_id",
        has_source=True,
        sort_columns=("logged_at", "dataset", "instrument_id"),
    ),
}


def _validate_path_segment(value: str, *, label: str) -> str:
    text = value.strip()
    if (
        not text
        or "/" in text
        or "\\" in text
        or ".." in text
        or not _SAFE_SEGMENT_RE.match(text)
    ):
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid {label} path segment: {value!r}",
            details={label: value},
        )
    return text


def _format_partition_key(partition_key: str | date) -> str:
    if isinstance(partition_key, datetime):
        raise QuantError(
            code=CFG_INVALID,
            message=f"partition_key must be str or datetime.date, not datetime: {partition_key!r}",
            details={"partition_key": repr(partition_key)},
        )
    if isinstance(partition_key, date):
        return partition_key.isoformat()
    return _validate_path_segment(partition_key, label="partition_key")


def _new_batch_id() -> str:
    return f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}_{uuid.uuid4().hex[:8]}"


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        res = pd.isna(value)
        if isinstance(res, bool):
            return res
    except (TypeError, ValueError):
        pass
    return False


def _coerce_optional_date(value: Any) -> date | None:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            if _COMPACT_DATE_RE.match(text):
                return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
            return date.fromisoformat(text)
        except ValueError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"malformed date value: {value!r}",
                details={"value": repr(value), "error": str(exc)},
            ) from exc
    raise QuantError(
        code=CFG_INVALID,
        message=f"unsupported date value: {value!r}",
        details={"value": repr(value)},
    )


def _coerce_optional_timestamp(value: Any) -> datetime | None:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
    elif isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.strip())
        except ValueError as exc:
            raise QuantError(
                code=CFG_INVALID,
                message=f"malformed timestamp value: {value!r}",
                details={"value": repr(value), "error": str(exc)},
            ) from exc
    else:
        raise QuantError(
            code=CFG_INVALID,
            message=f"unsupported timestamp value: {value!r}",
            details={"value": repr(value)},
        )
    if dt.tzinfo is None:
        raise QuantError(
            code=CFG_INVALID,
            message=f"timestamp must be timezone-aware: {value!r}",
            details={"value": repr(value)},
        )
    return dt.astimezone(UTC)


def _coerce_optional_float(value: Any) -> float | None:
    if _is_null(value):
        return None
    try:
        if isinstance(value, Decimal):
            return float(value)
        return float(value)
    except (TypeError, ValueError) as exc:
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid float value: {value!r}",
            details={"value": repr(value), "error": str(exc)},
        ) from exc


def _coerce_optional_int(value: Any) -> int | None:
    if _is_null(value):
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            raise QuantError(
                code=CFG_INVALID,
                message=f"non-integer float value for integer column: {value!r}",
                details={"value": repr(value)},
            )
        return int(value)
    if isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            raise QuantError(
                code=CFG_INVALID,
                message=f"non-integer Decimal value for integer column: {value!r}",
                details={"value": repr(value)},
            )
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise QuantError(
            code=CFG_INVALID,
            message=f"invalid integer value: {value!r}",
            details={"value": repr(value), "error": str(exc)},
        ) from exc


def _coerce_optional_bool(value: Any) -> bool | None:
    if _is_null(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        norm = value.strip().lower()
        if norm in ("1", "true"):
            return True
        if norm in ("0", "false"):
            return False
    raise QuantError(
        code=CFG_INVALID,
        message=f"unsupported bool value: {value!r}",
        details={"value": repr(value)},
    )


def _coerce_optional_str(value: Any) -> str | None:
    if _is_null(value):
        return None
    return str(value)


def _df_to_arrow_table(df: pd.DataFrame, schema: pa.Schema) -> pa.Table:
    """Convert a DataFrame to an explicitly typed PyArrow Table matching ``schema``."""
    arrays: list[pa.Array] = []
    for fld in schema:
        raw_vals = df[fld.name].tolist() if len(df) > 0 else []
        dtype = fld.type
        coerced: list[Any]
        if pa.types.is_date32(dtype):
            coerced = [_coerce_optional_date(v) for v in raw_vals]
        elif pa.types.is_timestamp(dtype):
            coerced = [_coerce_optional_timestamp(v) for v in raw_vals]
        elif pa.types.is_floating(dtype):
            coerced = [_coerce_optional_float(v) for v in raw_vals]
        elif pa.types.is_integer(dtype):
            coerced = [_coerce_optional_int(v) for v in raw_vals]
        elif pa.types.is_boolean(dtype):
            coerced = [_coerce_optional_bool(v) for v in raw_vals]
        elif pa.types.is_string(dtype):
            coerced = [_coerce_optional_str(v) for v in raw_vals]
        else:
            coerced = raw_vals
        arrays.append(pa.array(coerced, type=dtype))
    return pa.Table.from_arrays(arrays, schema=schema)


def _arrow_to_df(table: pa.Table) -> pd.DataFrame:
    df: pd.DataFrame = table.to_pandas()
    return df


def _read_parquet_strict(path: Path, *, dataset: str) -> pa.Table:
    try:
        return pq.read_table(path)
    except Exception as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"failed to read canonical {dataset!r} Parquet file {path}: {exc}",
            details={"dataset": dataset, "path": str(path), "error": str(exc)},
        ) from exc


def _valid_generation_source_datasets(scope: str) -> frozenset[str]:
    if scope == "financial_pit":
        return frozenset({"financial_pit"})
    if scope == "market":
        return (
            frozenset(CANONICAL_SPECS)
            - _NON_WRITABLE_CANONICAL_DATASETS
            - _NO_GENERATION_DATASETS
            - {"financial_pit"}
        )
    return frozenset()


def _validate_and_load_generation_registry_table(
    table: pa.Table,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Strictly validate ``canonical_generations.parquet`` Arrow table and return keyed rows."""
    spec = CANONICAL_SPECS["canonical_generations"]
    expected_cols = spec.columns
    if list(table.column_names) != expected_cols:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"canonical_generations schema columns mismatch: "
                f"expected {expected_cols}, got {list(table.column_names)}"
            ),
            details={
                "dataset": "canonical_generations",
                "expected_columns": expected_cols,
                "actual_columns": list(table.column_names),
            },
        )

    for col_name in ("scope", "key", "last_dataset", "last_reason"):
        col_type = table.schema.field(col_name).type
        if not (pa.types.is_string(col_type) or pa.types.is_large_string(col_type)):
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical_generations.{col_name} must be string, got Arrow type {col_type}"
                ),
                details={
                    "dataset": "canonical_generations",
                    "column": col_name,
                    "arrow_type": str(col_type),
                },
            )

    gen_type = table.schema.field("generation").type
    if not pa.types.is_integer(gen_type):
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"canonical_generations.generation must be physical integer, "
                f"got Arrow type {gen_type}"
            ),
            details={
                "dataset": "canonical_generations",
                "column": "generation",
                "arrow_type": str(gen_type),
            },
        )

    upd_type = table.schema.field("updated_at").type
    if not pa.types.is_timestamp(upd_type) or upd_type.tz is None:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=(
                f"canonical_generations.updated_at must be timezone-aware timestamp, "
                f"got Arrow type {upd_type}"
            ),
            details={
                "dataset": "canonical_generations",
                "column": "updated_at",
                "arrow_type": str(upd_type),
            },
        )

    for col_name in expected_cols:
        null_cnt = table.column(col_name).null_count
        if null_cnt > 0:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical_generations.{col_name} contains {null_cnt} NULL value(s)"
                ),
                details={
                    "dataset": "canonical_generations",
                    "column": col_name,
                    "null_count": int(null_cnt),
                },
            )

    scopes = table.column("scope").to_pylist()
    keys = table.column("key").to_pylist()
    gens = table.column("generation").to_pylist()
    updated_ats = table.column("updated_at").to_pylist()
    last_datasets = table.column("last_dataset").to_pylist()
    last_reasons = table.column("last_reason").to_pylist()

    rows_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for idx in range(table.num_rows):
        sc = scopes[idx]
        ky = keys[idx]
        gn = gens[idx]
        upd = updated_ats[idx]
        ds = last_datasets[idx]
        rsn = last_reasons[idx]

        if sc not in _VALID_QUALITY_SCOPES:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"canonical_generations invalid scope {sc!r} at row {idx}",
                details={"dataset": "canonical_generations", "row_index": idx, "scope": sc},
            )

        if sc == "market":
            valid_key = False
            if isinstance(ky, str) and _ISO_DATE_KEY_RE.match(ky):
                try:
                    valid_key = date.fromisoformat(ky).isoformat() == ky
                except ValueError:
                    valid_key = False
            if not valid_key:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"canonical_generations invalid market key {ky!r} at row {idx} "
                        f"(expected YYYY-MM-DD)"
                    ),
                    details={"dataset": "canonical_generations", "row_index": idx, "key": ky},
                )
        else:
            if ky != _FINANCIAL_GENERATION_KEY:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"canonical_generations invalid financial_pit key {ky!r} at row {idx} "
                        f"(expected {_FINANCIAL_GENERATION_KEY!r})"
                    ),
                    details={"dataset": "canonical_generations", "row_index": idx, "key": ky},
                )

        if isinstance(gn, bool) or not isinstance(gn, int) or gn < 1 or gn > INT64_MAX:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical_generations.generation must be in [1, {INT64_MAX}], "
                    f"got {gn!r} at row {idx}"
                ),
                details={
                    "dataset": "canonical_generations",
                    "row_index": idx,
                    "generation": repr(gn),
                },
            )

        valid_datasets = _valid_generation_source_datasets(sc)
        if ds not in valid_datasets:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical_generations invalid last_dataset {ds!r} "
                    f"for scope {sc!r} at row {idx}"
                ),
                details={
                    "dataset": "canonical_generations",
                    "row_index": idx,
                    "scope": sc,
                    "last_dataset": ds,
                },
            )

        if rsn != _CANONICAL_GENERATION_REASON:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"canonical_generations invalid last_reason {rsn!r} at row {idx} "
                    f"(expected {_CANONICAL_GENERATION_REASON!r})"
                ),
                details={
                    "dataset": "canonical_generations",
                    "row_index": idx,
                    "last_reason": rsn,
                },
            )

        composite = (sc, ky)
        if composite in rows_by_key:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=f"canonical_generations duplicate key {composite!r} at row {idx}",
                details={
                    "dataset": "canonical_generations",
                    "row_index": idx,
                    "scope": sc,
                    "key": ky,
                },
            )

        rows_by_key[composite] = {
            "scope": sc,
            "key": ky,
            "generation": gn,
            "updated_at": upd,
            "last_dataset": ds,
            "last_reason": rsn,
        }

    return rows_by_key


def _aggregate_trade_cal_states(df: pd.DataFrame) -> dict[date, str]:
    """Aggregate ``trade_cal`` rows per date into ``open`` / ``closed`` / ``null``."""
    states: dict[date, str] = {}
    if df.empty:
        return states
    for d_val, open_val in zip(
        df["trade_date"].tolist(),
        df["is_open"].tolist(),
        strict=True,
    ):
        d = _coerce_optional_date(d_val)
        if d is None:
            continue
        cur = states.get(d)
        if _is_null(open_val):
            if cur is None:
                states[d] = "null"
        elif bool(open_val):
            states[d] = "open"
        else:
            if cur != "open":
                states[d] = "closed"
    return states


def _trailing_five_coverage_inputs(
    target_date: date,
    cal_states: dict[date, str],
    daily_counts: dict[date, int],
) -> tuple[tuple[date, int], ...]:
    """Compute exact trailing-5 coverage inputs for ``target_date`` matching ``quality.py``."""
    if cal_states:
        open_prior = sorted(
            (d for d, st in cal_states.items() if st == "open" and d < target_date),
            reverse=True,
        )[:5]
        return tuple((d, daily_counts.get(d, 0)) for d in open_prior)
    daily_prior = sorted(
        (d for d, cnt in daily_counts.items() if cnt > 0 and d < target_date),
        reverse=True,
    )[:5]
    return tuple((d, daily_counts[d]) for d in daily_prior)


def _extract_arrow_dates_strict(
    table: pa.Table,
    col_name: str,
    *,
    path: Path,
) -> list[date | None]:
    """Extract Python ``date | None`` values from an Arrow column, rejecting non-date types."""
    if col_name not in table.column_names:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"canonical financial_pit Parquet {path} is missing column {col_name!r}",
            details={"dataset": "financial_pit", "path": str(path), "column": col_name},
        )
    dtype = table.schema.field(col_name).type
    if pa.types.is_null(dtype):
        return [None] * table.num_rows
    if pa.types.is_date(dtype):
        out: list[date | None] = []
        for v in table.column(col_name).to_pylist():
            if v is None:
                out.append(None)
            elif isinstance(v, datetime):
                out.append(v.date())
            elif isinstance(v, date):
                out.append(v)
            else:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"unexpected date value in {path} column {col_name!r}: {v!r}"
                    ),
                    details={
                        "dataset": "financial_pit",
                        "path": str(path),
                        "column": col_name,
                        "value": repr(v),
                    },
                )
        return out
    if pa.types.is_timestamp(dtype):
        return [
            None if v is None else v.date() for v in table.column(col_name).to_pylist()
        ]
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        parsed: list[date | None] = []
        for v in table.column(col_name).to_pylist():
            if v is None:
                parsed.append(None)
                continue
            text = str(v).strip()
            if not text:
                parsed.append(None)
                continue
            try:
                parsed.append(date.fromisoformat(text))
            except ValueError as exc:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"invalid ISO date string in {path} column {col_name!r}: {v!r}"
                    ),
                    details={
                        "dataset": "financial_pit",
                        "path": str(path),
                        "column": col_name,
                        "value": repr(v),
                    },
                ) from exc
        return parsed

    raise QuantError(
        code=DATA_QUALITY_BLOCKER,
        message=(
            f"canonical financial_pit Parquet {path} has non-date physical column "
            f"{col_name!r}: {dtype}"
        ),
        details={
            "dataset": "financial_pit",
            "path": str(path),
            "column": col_name,
            "arrow_type": str(dtype),
        },
    )


def _validate_financial_pit_file_full(path: Path) -> pa.Schema:
    """Strictly validate a canonical ``financial_pit`` Parquet file's physical ``update_flag``
    integer type AND every row's ``{0, 1}`` value."""
    try:
        schema = pq.read_schema(path)
    except Exception as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"unreadable canonical financial_pit Parquet {path}: {exc}",
            details={"dataset": "financial_pit", "path": str(path), "error": str(exc)},
        ) from exc

    flag_type = schema.field("update_flag").type if "update_flag" in schema.names else None
    validate_financial_update_flag_arrow_type(flag_type, path=path)

    try:
        flag_table = pq.read_table(path, columns=["update_flag"])
    except Exception as exc:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"unreadable canonical financial_pit Parquet {path}: {exc}",
            details={"dataset": "financial_pit", "path": str(path), "error": str(exc)},
        ) from exc

    for v in flag_table.column("update_flag").to_pylist():
        validate_financial_update_flag_scalar(
            v,
            error_code=DATA_QUALITY_BLOCKER,
            context={"dataset": "financial_pit", "path": str(path), "column": "update_flag"},
        )
    return schema


def _unify_financial_pit_arrow_tables(
    tables: list[tuple[Path, pa.Table]],
    *,
    spec: DatasetSpec,
) -> tuple[pa.Table, bool]:
    """Losslessly unify participating ``financial_pit`` Arrow tables across integer widths.

    Returns ``(combined_table, overflow_uint64)``. When any row holds an unsigned 64-bit
    ``update_flag > INT64_MAX``, unifies ``update_flag`` as ``decimal128(20, 0)`` so DuckDB
    SQL checks and Python inspection observe the exact out-of-range value without overflow.
    """
    overflow_uint64 = False
    for _path, tbl in tables:
        flag_col = tbl.column("update_flag")
        if pa.types.is_uint64(flag_col.type):
            for v in flag_col.to_pylist():
                if v is not None and int(v) > INT64_MAX:
                    overflow_uint64 = True
                    break
        if overflow_uint64:
            break

    aligned: list[pa.Table] = []
    for path, tbl in tables:
        n = tbl.num_rows
        cols_dict: dict[str, pa.Array] = {}
        for fld in spec.schema:
            name = fld.name
            if name == "update_flag":
                raw_flags = tbl.column("update_flag").to_pylist()
                if overflow_uint64:
                    cols_dict[name] = pa.array(
                        [None if v is None else Decimal(int(v)) for v in raw_flags],
                        type=pa.decimal128(20, 0),
                    )
                else:
                    cols_dict[name] = pa.array(
                        [None if v is None else int(v) for v in raw_flags],
                        type=pa.int64(),
                    )
                continue

            if name not in tbl.column_names:
                if name == "report_type":
                    cols_dict[name] = pa.array(["1"] * n, type=pa.string())
                    continue
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=f"canonical financial_pit Parquet {path} missing column {name!r}",
                    details={
                        "dataset": "financial_pit",
                        "path": str(path),
                        "column": name,
                    },
                )

            col = tbl.column(name)
            col_type = col.type
            if name in ("report_period_end", "ann_date"):
                dates = _extract_arrow_dates_strict(tbl, name, path=path)
                cols_dict[name] = pa.array(dates, type=pa.date32())
            elif name == "report_period":
                if pa.types.is_null(col_type):
                    cols_dict[name] = pa.nulls(n, type=pa.int64())
                elif pa.types.is_integer(col_type):
                    cols_dict[name] = pa.array(
                        [None if v is None else int(v) for v in col.to_pylist()],
                        type=pa.int64(),
                    )
                else:
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            f"canonical financial_pit Parquet {path} column 'report_period' "
                            f"has non-integer physical type {col_type}"
                        ),
                        details={
                            "dataset": "financial_pit",
                            "path": str(path),
                            "column": "report_period",
                            "arrow_type": str(col_type),
                        },
                    )
            elif name == "value":
                if pa.types.is_null(col_type):
                    cols_dict[name] = pa.nulls(n, type=pa.float64())
                elif pa.types.is_floating(col_type) or pa.types.is_integer(col_type):
                    cols_dict[name] = col.cast(pa.float64())
                else:
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            f"canonical financial_pit Parquet {path} column 'value' has "
                            f"non-numeric physical type {col_type}"
                        ),
                        details={
                            "dataset": "financial_pit",
                            "path": str(path),
                            "column": "value",
                            "arrow_type": str(col_type),
                        },
                    )
            else:
                if pa.types.is_null(col_type):
                    cols_dict[name] = pa.nulls(n, type=pa.string())
                else:
                    cols_dict[name] = col.cast(pa.string())
        aligned.append(pa.table(cols_dict))

    combined = pa.concat_tables(aligned) if len(aligned) > 1 else aligned[0]
    return combined, overflow_uint64


def _financial_arrow_to_df(
    table: pa.Table,
    *,
    overflow_uint64: bool,
) -> pd.DataFrame:
    """Convert unified ``financial_pit`` Arrow table to Pandas without float integer coercion."""
    spec = CANONICAL_SPECS["financial_pit"]
    if table.num_rows == 0:
        return _empty_df_for_spec(spec)

    other_cols = [c for c in spec.columns if c not in ("update_flag", "report_period")]
    df: pd.DataFrame = table.select(other_cols).to_pandas()
    df["report_period"] = pd.array(
        table.column("report_period").to_pylist(), dtype="Int64"
    )
    raw_flags = table.column("update_flag").to_pylist()
    if overflow_uint64:
        df["update_flag"] = pd.Series(
            [None if v is None else int(v) for v in raw_flags],
            dtype=object,
        )
    else:
        df["update_flag"] = pd.array(raw_flags, dtype="Int64")
    result: pd.DataFrame = df.loc[:, list(spec.columns)]
    return result


def _quality_log_arrow_to_df(table: pa.Table) -> pd.DataFrame:
    """Validate and project a persisted ``quality_log`` Arrow table into the frozen 13-col DF."""
    validate_quality_log_evidence_columns(table)
    spec = CANONICAL_SPECS["quality_log"]
    n = table.num_rows
    if n == 0:
        return _empty_df_for_spec(spec)

    cols = set(table.column_names)
    base_cols = [
        "trade_date",
        "layer",
        "status",
        "blocker_count",
        "warning_count",
        "checked_at",
        "available_at",
        "availability_basis",
    ]
    missing_base = [c for c in base_cols if c not in cols]
    if missing_base:
        raise QuantError(
            code=DATA_QUALITY_BLOCKER,
            message=f"quality_log Parquet missing required columns: {missing_base}",
            details={"dataset": "quality_log", "missing_columns": missing_base},
        )

    base_df = table.select(base_cols).to_pandas()
    scope_vals = (
        [normalize_quality_scope(v) for v in table.column("scope").to_pylist()]
        if "scope" in cols
        else ["market"] * n
    )
    report_uri_vals = (
        table.column("report_uri").to_pylist() if "report_uri" in cols else [None] * n
    )
    gen_vals = (
        table.column("data_generation").to_pylist() if "data_generation" in cols else [None] * n
    )
    fp_vals = (
        table.column("policy_fingerprint").to_pylist()
        if "policy_fingerprint" in cols
        else [None] * n
    )
    seq_vals = (
        table.column("evidence_seq").to_pylist()
        if "evidence_seq" in cols
        else list(range(1, n + 1))
    )

    out = pd.DataFrame(
        {
            "trade_date": base_df["trade_date"],
            "layer": base_df["layer"],
            "scope": scope_vals,
            "status": base_df["status"],
            "blocker_count": base_df["blocker_count"],
            "warning_count": base_df["warning_count"],
            "checked_at": base_df["checked_at"],
            "available_at": base_df["available_at"],
            "availability_basis": base_df["availability_basis"],
            "report_uri": report_uri_vals,
            "data_generation": pd.array(gen_vals, dtype="Int64"),
            "policy_fingerprint": fp_vals,
            "evidence_seq": pd.array(seq_vals, dtype="int64"),
        }
    )
    return out[spec.columns]


def _coerce_strict_non_negative_int64(value: Any, *, field_name: str) -> int | None:
    if _is_null(value):
        return None
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise QuantError(
            code=CFG_INVALID,
            message=f"{field_name} must be a non-negative int64 integer or None, got {value!r}",
            details={"field": field_name, "value": repr(value)},
        )
    iv = int(value)
    if iv < 0 or iv > INT64_MAX:
        raise QuantError(
            code=CFG_INVALID,
            message=f"{field_name} out of non-negative int64 range [0, {INT64_MAX}]: {iv}",
            details={"field": field_name, "value": iv},
        )
    return iv


def _referenced_lazy_datasets(sql: str) -> list[str]:
    stripped = _SQL_COMMENT_OR_STRING_RE.sub(" ", sql)
    found: list[str] = []
    for name in sorted(_LAZY_VIEW_DATASETS):
        if re.search(rf"\b{re.escape(name)}\b", stripped, flags=re.IGNORECASE):
            found.append(name)
    return found


def _empty_df_for_spec(spec: DatasetSpec) -> pd.DataFrame:
    empty_table = pa.Table.from_arrays(
        [pa.array([], type=fld.type) for fld in spec.schema],
        schema=spec.schema,
    )
    df = _arrow_to_df(empty_table)
    if spec.name == "quality_log":
        df["data_generation"] = pd.array([], dtype="Int64")
        df["evidence_seq"] = pd.array([], dtype="int64")
    return df


def _atomic_write_parquet(
    table: pa.Table,
    target: Path,
    *,
    publish_root: Path | None = None,
) -> Path:
    """Atomically write a PyArrow table to Parquet via temp file + fsync + os.replace."""
    return atomic_write_parquet(table, target, publish_root=publish_root)


def _arrow_type_to_duckdb(dtype: pa.DataType) -> str:
    if pa.types.is_date32(dtype):
        return "DATE"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMPTZ"
    if pa.types.is_floating(dtype):
        return "DOUBLE"
    if pa.types.is_int8(dtype):
        return "TINYINT"
    if pa.types.is_int32(dtype):
        return "INTEGER"
    if pa.types.is_integer(dtype):
        return "BIGINT"
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    return "VARCHAR"


def _sql_quote_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _sort_df(df: pd.DataFrame, sort_columns: Sequence[str]) -> pd.DataFrame:
    if df.empty or not sort_columns:
        return df.reset_index(drop=True)
    return df.sort_values(
        by=list(sort_columns),
        ascending=True,
        na_position="last",
        kind="mergesort",
    ).reset_index(drop=True)


def _normalize_cell(value: Any) -> Any:
    if _is_null(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def _values_equal(old_val: Any, new_val: Any) -> bool:
    a = _normalize_cell(old_val)
    b = _normalize_cell(new_val)
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return bool(a == b)


def _format_rev_value(value: Any) -> str | None:
    norm = _normalize_cell(value)
    if norm is None:
        return None
    if isinstance(norm, date) and not isinstance(norm, datetime):
        return norm.isoformat()
    return str(norm)


def _row_key(row: dict[str, Any], key_columns: Sequence[str]) -> tuple[Any, ...]:
    return tuple(_normalize_cell(row[col]) for col in key_columns)


def _extract_revision_instrument(spec: DatasetSpec, row: dict[str, Any]) -> str:
    if spec.instrument_column is not None:
        val = _normalize_cell(row.get(spec.instrument_column))
        return str(val) if val is not None else ""
    if "exchange" in row:
        val = _normalize_cell(row.get("exchange"))
        return str(val) if val is not None else ""
    return ""


def _extract_revision_date(spec: DatasetSpec, row: dict[str, Any]) -> date | None:
    if spec.date_column is not None:
        return _coerce_optional_date(row.get(spec.date_column))
    return None


def _row_to_checkpoint(row: tuple[Any, ...]) -> SyncCheckpoint:
    return SyncCheckpoint(
        dataset=str(row[0]),
        checkpoint_key=str(row[1]),
        status=row[2],
        source=str(row[3]) if row[3] is not None else None,
        row_count=int(row[4]),
        updated_at=row[5],
        note=str(row[6]) if row[6] is not None else None,
    )


class DataStore:
    """Layered local Parquet + DuckDB store for raw archives and canonical market tables."""

    def __init__(
        self,
        root: Path,
        *,
        sources_config: SourcesConfig | None = None,
    ) -> None:
        self.root = Path(root).resolve()
        self.raw_dir = self.root / "raw"
        self.canonical_dir = self.root / "canonical"
        self.duckdb_path = self.root / "qw.duckdb"
        self._sources_config = sources_config
        with store_workflow(self.root):
            self.raw_dir.mkdir(parents=True, exist_ok=True)
            self.canonical_dir.mkdir(parents=True, exist_ok=True)
            self.init_duckdb()

    # ------------------------------------------------------------------
    # DuckDB connection, canonical views, and sync_checkpoints
    # ------------------------------------------------------------------

    @contextmanager
    def duckdb_connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Yield a short-lived DuckDB connection to ``qw.duckdb`` and close it cleanly."""
        with store_workflow(self.root):
            con = duckdb.connect(str(self.duckdb_path))
            try:
                yield con
            finally:
                con.close()

    def init_duckdb(self) -> None:
        """Initialize ``qw.duckdb`` checkpoint table and eager canonical views."""
        with self.duckdb_connection() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_checkpoints (
                    dataset VARCHAR NOT NULL,
                    checkpoint_key VARCHAR NOT NULL,
                    status VARCHAR NOT NULL,
                    source VARCHAR,
                    row_count BIGINT NOT NULL DEFAULT 0,
                    updated_at TIMESTAMPTZ NOT NULL,
                    note VARCHAR,
                    PRIMARY KEY (dataset, checkpoint_key)
                )
                """
            )
            for name in CANONICAL_SPECS:
                if name in _LAZY_VIEW_DATASETS:
                    continue
                self._refresh_view_on_connection(con, name)

    def _invalidate_view(self, dataset: str) -> None:
        """Drop a lazy DuckDB view so the next explicit query/refresh re-validates from disk."""
        spec = self.get_spec(dataset)
        with self.duckdb_connection() as con:
            con.execute(f"DROP VIEW IF EXISTS {spec.name}")

    def _refresh_view_on_connection(
        self,
        con: duckdb.DuckDBPyConnection,
        dataset: str,
    ) -> None:
        spec = self.get_spec(dataset)
        if spec.name == "canonical_generations":
            try:
                self.validate_generation_registry()
            except Exception:
                con.execute(f"DROP VIEW IF EXISTS {spec.name}")
                raise
        files = self.canonical_files(dataset)
        if not files:
            cols_sql = ", ".join(
                f"CAST(NULL AS {_arrow_type_to_duckdb(fld.type)}) AS {fld.name}"
                for fld in spec.schema
            )
            con.execute(f"CREATE OR REPLACE VIEW {spec.name} AS SELECT {cols_sql} WHERE FALSE")
            return

        if spec.name == "financial_pit":
            try:
                all_col_names: set[str] = set()
                for part_path in files:
                    part_schema = _validate_financial_pit_file_full(part_path)
                    all_col_names.update(part_schema.names)
            except Exception:
                con.execute(f"DROP VIEW IF EXISTS {spec.name}")
                raise
            file_list_sql = ", ".join(f"'{_sql_quote_path(p)}'" for p in files)
            col_exprs: list[str] = []
            for fld in spec.schema:
                if fld.name == "update_flag":
                    col_exprs.append("CAST(update_flag AS TINYINT) AS update_flag")
                elif fld.name == "report_type":
                    if "report_type" not in all_col_names:
                        col_exprs.append("CAST('1' AS VARCHAR) AS report_type")
                    else:
                        col_exprs.append(
                            "COALESCE(CAST(report_type AS VARCHAR), '1') AS report_type"
                        )
                else:
                    col_exprs.append(fld.name)
            cols_sql = ", ".join(col_exprs)
            con.execute(
                f"CREATE OR REPLACE VIEW {spec.name} AS "
                f"SELECT {cols_sql} FROM read_parquet([{file_list_sql}], "
                f"hive_partitioning=false, union_by_name=true)"
            )
            return

        if spec.partitioned_by_year:
            glob_expr = _sql_quote_path(
                self.canonical_dir / spec.name / "year=*" / "part.parquet"
            )
            con.execute(
                f"CREATE OR REPLACE VIEW {spec.name} AS "
                f"SELECT * FROM read_parquet('{glob_expr}', hive_partitioning=false)"
            )
        else:
            file_path = self.canonical_path(spec.name)
            file_expr = _sql_quote_path(file_path)
            if spec.name == "quality_log":
                try:
                    raw_table = _read_parquet_strict(file_path, dataset="quality_log")
                    validate_quality_log_evidence_columns(raw_table)
                except Exception:
                    con.execute(f"DROP VIEW IF EXISTS {spec.name}")
                    raise
                proj_sql = quality_log_projection_sql(
                    f"read_parquet('{file_expr}', file_row_number=true)",
                    raw_table.column_names,
                    row_number_sql="file_row_number",
                )
                con.execute(f"CREATE OR REPLACE VIEW {spec.name} AS {proj_sql}")
                return
            con.execute(
                f"CREATE OR REPLACE VIEW {spec.name} AS "
                f"SELECT * FROM read_parquet('{file_expr}')"
            )

    def refresh_views(self, datasets: Sequence[str] | None = None) -> None:
        """Refresh DuckDB canonical views for specified datasets (or all)."""
        target_names = list(CANONICAL_SPECS) if datasets is None else list(datasets)
        with self.duckdb_connection() as con:
            for name in target_names:
                self._refresh_view_on_connection(con, name)

    def query(
        self,
        sql: str,
        params: Sequence[Any] | None = None,
    ) -> pd.DataFrame:
        """Execute a DuckDB SQL query against ``qw.duckdb`` and return a DataFrame."""
        lazy_refs = _referenced_lazy_datasets(sql)
        with self.duckdb_connection() as con:
            for name in lazy_refs:
                self._refresh_view_on_connection(con, name)
            if params is None:
                return con.execute(sql).fetchdf()
            return con.execute(sql, list(params)).fetchdf()

    def record_checkpoint(
        self,
        dataset: str,
        checkpoint_key: str,
        *,
        status: CheckpointStatus,
        source: str | None = None,
        row_count: int = 0,
        note: str | None = None,
    ) -> SyncCheckpoint:
        """Insert or update a ``sync_checkpoints`` entry in ``qw.duckdb``."""
        self.get_spec(dataset)
        now = datetime.now(UTC)
        with self.duckdb_connection() as con:
            con.execute(
                """
                INSERT INTO sync_checkpoints (
                    dataset, checkpoint_key, status, source, row_count, updated_at, note
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (dataset, checkpoint_key) DO UPDATE SET
                    status = EXCLUDED.status,
                    source = EXCLUDED.source,
                    row_count = EXCLUDED.row_count,
                    updated_at = EXCLUDED.updated_at,
                    note = EXCLUDED.note
                """,
                [dataset, checkpoint_key, status, source, int(row_count), now, note],
            )
        return SyncCheckpoint(
            dataset=dataset,
            checkpoint_key=checkpoint_key,
            status=status,
            source=source,
            row_count=int(row_count),
            updated_at=now,
            note=note,
        )

    def get_checkpoint(self, dataset: str, checkpoint_key: str) -> SyncCheckpoint | None:
        """Fetch a single checkpoint by ``(dataset, checkpoint_key)``."""
        with self.duckdb_connection() as con:
            row = con.execute(
                """
                SELECT dataset, checkpoint_key, status, source, row_count, updated_at, note
                FROM sync_checkpoints
                WHERE dataset = ? AND checkpoint_key = ?
                """,
                [dataset, checkpoint_key],
            ).fetchone()
        if row is None:
            return None
        return _row_to_checkpoint(row)

    def is_checkpoint_completed(self, dataset: str, checkpoint_key: str) -> bool:
        """Return True iff ``(dataset, checkpoint_key)`` is recorded as ``completed``."""
        cp = self.get_checkpoint(dataset, checkpoint_key)
        return cp is not None and cp.status == "completed"

    def list_checkpoints(
        self,
        dataset: str | None = None,
        status: CheckpointStatus | None = None,
    ) -> list[SyncCheckpoint]:
        """List checkpoints filtered optionally by ``dataset`` and/or ``status``."""
        clauses: list[str] = []
        params: list[Any] = []
        if dataset is not None:
            clauses.append("dataset = ?")
            params.append(dataset)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT dataset, checkpoint_key, status, source, row_count, updated_at, note "
            f"FROM sync_checkpoints{where_sql} ORDER BY dataset, checkpoint_key"
        )
        with self.duckdb_connection() as con:
            rows = con.execute(sql, params).fetchall()
        return [_row_to_checkpoint(row) for row in rows]

    def clear_checkpoints(self, dataset: str | None = None) -> None:
        """Delete checkpoints for ``dataset`` (or all datasets if ``dataset is None``)."""
        with self.duckdb_connection() as con:
            if dataset is None:
                con.execute("DELETE FROM sync_checkpoints")
            else:
                con.execute("DELETE FROM sync_checkpoints WHERE dataset = ?", [dataset])

    # ------------------------------------------------------------------
    # Raw archive layer: raw/{provider}/{dataset}/{key}/{batch_id}.parquet
    # ------------------------------------------------------------------

    def _raw_key_dir(self, provider: str, dataset: str, partition_key: str | date) -> Path:
        safe_provider = _validate_path_segment(provider, label="provider")
        safe_dataset = _validate_path_segment(dataset, label="dataset")
        safe_key = _format_partition_key(partition_key)
        return self.raw_dir / safe_provider / safe_dataset / safe_key

    def raw_path(
        self,
        provider: str,
        dataset: str,
        partition_key: str | date,
        *,
        batch_id: str | None = None,
    ) -> Path:
        """Return isolated batch path ``raw/{provider}/{dataset}/{key}/{batch_id}.parquet``.

        When ``batch_id`` is ``None``, returns the latest archived batch file for that key
        if one exists, or the key directory otherwise.
        """
        key_dir = self._raw_key_dir(provider, dataset, partition_key)
        if batch_id is not None:
            safe_batch = _validate_path_segment(batch_id, label="batch_id")
            return key_dir / f"{safe_batch}.parquet"
        if key_dir.is_dir():
            batches = sorted(
                p for p in key_dir.glob("*.parquet") if not p.name.startswith(".tmp-")
            )
            if batches:
                return batches[-1]
        return key_dir

    def write_raw(
        self,
        provider: str,
        dataset: str,
        df: pd.DataFrame,
        partition_key: str | date,
        *,
        batch_id: str | None = None,
    ) -> Path:
        """Atomically archive raw provider data under a batch-unique file without overwriting."""
        resolved_batch = (
            _validate_path_segment(batch_id, label="batch_id")
            if batch_id is not None
            else _new_batch_id()
        )
        target = self._raw_key_dir(provider, dataset, partition_key) / f"{resolved_batch}.parquet"
        if target.exists():
            raise QuantError(
                code=CFG_INVALID,
                message=f"raw archive batch already exists: {target}",
                details={
                    "provider": provider,
                    "dataset": dataset,
                    "batch_id": resolved_batch,
                },
            )
        table = pa.Table.from_pandas(df, preserve_index=False)
        return _atomic_write_parquet(table, target)

    def read_raw(
        self,
        provider: str,
        dataset: str,
        partition_key: str | date,
        *,
        batch_id: str | None = None,
    ) -> pd.DataFrame:
        """Read a previously archived raw Parquet batch (defaults to latest batch for key)."""
        target = self.raw_path(provider, dataset, partition_key, batch_id=batch_id)
        if not target.is_file():
            raise QuantError(
                code=CFG_INVALID,
                message=f"raw archive not found: {target}",
                details={
                    "provider": provider,
                    "dataset": dataset,
                    "batch_id": batch_id,
                    "path": str(target),
                },
            )
        return _arrow_to_df(pq.read_table(target))

    def list_raw(
        self,
        provider: str,
        dataset: str,
        *,
        partition_key: str | date | None = None,
    ) -> list[Path]:
        """List archived raw Parquet batch files for ``(provider, dataset)`` in sorted order."""
        safe_provider = _validate_path_segment(provider, label="provider")
        safe_dataset = _validate_path_segment(dataset, label="dataset")
        if partition_key is not None:
            key_dir = self._raw_key_dir(safe_provider, safe_dataset, partition_key)
            if not key_dir.is_dir():
                return []
            return sorted(
                p for p in key_dir.glob("*.parquet") if not p.name.startswith(".tmp-")
            )

        base_dir = self.raw_dir / safe_provider / safe_dataset
        if not base_dir.is_dir():
            return []
        return sorted(
            p for p in base_dir.rglob("*.parquet") if not p.name.startswith(".tmp-")
        )

    # ------------------------------------------------------------------
    # Canonical Parquet layer
    # ------------------------------------------------------------------

    @staticmethod
    def get_spec(dataset: str) -> DatasetSpec:
        """Return the canonical ``DatasetSpec`` or raise ``CFG_INVALID``."""
        spec = CANONICAL_SPECS.get(dataset)
        if spec is None:
            raise QuantError(
                code=CFG_INVALID,
                message=f"unknown canonical dataset: {dataset!r}",
                details={"dataset": dataset, "known_datasets": sorted(CANONICAL_SPECS)},
            )
        return spec

    def canonical_path(self, dataset: str, *, year: int | None = None) -> Path:
        """Return the Parquet path for a single-file or annual-partitioned canonical table."""
        spec = self.get_spec(dataset)
        if spec.partitioned_by_year:
            if year is None:
                return self.canonical_dir / spec.name
            return self.canonical_dir / spec.name / f"year={year:04d}" / "part.parquet"
        return self.canonical_dir / f"{spec.name}.parquet"

    def canonical_files(
        self,
        dataset: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> list[Path]:
        """Return existing Parquet files for ``dataset``, pruning year partitions when possible."""
        spec = self.get_spec(dataset)
        if not spec.partitioned_by_year:
            target = self.canonical_path(dataset)
            return [target] if target.is_file() else []

        base = self.canonical_dir / spec.name
        if not base.is_dir():
            return []

        files: list[Path] = []
        for child in sorted(base.iterdir()):
            if not child.is_dir():
                continue
            match = _YEAR_PARTITION_RE.match(child.name)
            if not match:
                continue
            yr = int(match.group(1))
            if start_date is not None and yr < start_date.year:
                continue
            if end_date is not None and yr > end_date.year:
                continue
            part = child / "part.parquet"
            if part.is_file():
                files.append(part)
        return files

    def _configured_primary(self, spec: DatasetSpec) -> str | None:
        if self._sources_config is not None and spec.name in self._sources_config.datasets:
            return self._sources_config.datasets[spec.name].primary
        return None

    def _prepare_canonical_df(
        self,
        spec: DatasetSpec,
        df: pd.DataFrame,
        *,
        source: str | None = None,
    ) -> tuple[pd.DataFrame, str | None]:
        clean_source: str | None = None
        if source is not None:
            clean_source = source.strip()
            if not clean_source:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"source argument for dataset {spec.name!r} must not be blank",
                    details={"dataset": spec.name, "source": source},
                )

        working = df.copy()
        if spec.has_source and "source" not in working.columns and clean_source is not None:
            working["source"] = clean_source

        if spec.name == "financial_pit":
            if "report_type" not in working.columns:
                working["report_type"] = "1"
            else:
                working["report_type"] = [
                    "1" if (_is_null(v) or not str(v).strip()) else str(v).strip()
                    for v in working["report_type"].tolist()
                ]
            if "update_flag" in working.columns:
                validated_flags = [
                    validate_financial_update_flag_scalar(
                        v,
                        error_code=CFG_INVALID,
                        context={"dataset": spec.name, "column": "update_flag"},
                    )
                    for v in working["update_flag"].tolist()
                ]
                working["update_flag"] = pd.array(validated_flags, dtype="int8")
        elif spec.name == "quality_log":
            if "scope" not in working.columns:
                working["scope"] = "market"
            else:
                normalized_scopes: list[str] = []
                invalid_scopes: set[str] = set()
                for v in working["scope"].tolist():
                    if _is_null(v):
                        normalized_scopes.append("market")
                        continue
                    scope_val = normalize_quality_scope(str(v))
                    if scope_val not in _VALID_QUALITY_SCOPES:
                        invalid_scopes.add(scope_val)
                    normalized_scopes.append(scope_val)
                if invalid_scopes:
                    raise QuantError(
                        code=CFG_INVALID,
                        message=(
                            f"invalid quality_log scope value(s): {sorted(invalid_scopes)}"
                        ),
                        details={
                            "dataset": spec.name,
                            "invalid_scopes": sorted(invalid_scopes),
                            "valid_scopes": sorted(_VALID_QUALITY_SCOPES),
                        },
                    )
                working["scope"] = normalized_scopes

            if "data_generation" not in working.columns:
                working["data_generation"] = pd.array([None] * len(working), dtype="Int64")
            else:
                validated_gens = [
                    _coerce_strict_non_negative_int64(v, field_name="data_generation")
                    for v in working["data_generation"].tolist()
                ]
                working["data_generation"] = pd.array(validated_gens, dtype="Int64")

            if "policy_fingerprint" not in working.columns:
                working["policy_fingerprint"] = [None] * len(working)
            else:
                validated_fps: list[str | None] = []
                for sc, fp_val in zip(
                    working["scope"].tolist(),
                    working["policy_fingerprint"].tolist(),
                    strict=True,
                ):
                    if _is_null(fp_val):
                        validated_fps.append(None)
                    else:
                        validated_fps.append(
                            validate_policy_fingerprint(
                                str(sc),
                                fp_val,
                                error_code=CFG_INVALID,
                            )
                        )
                working["policy_fingerprint"] = validated_fps

            if "evidence_seq" not in working.columns:
                working["evidence_seq"] = pd.array(
                    list(range(1, len(working) + 1)),
                    dtype="int64",
                )

        missing = [col for col in spec.columns if col not in working.columns]
        if missing:
            raise QuantError(
                code=CFG_INVALID,
                message=f"dataset {spec.name!r} missing required columns: {missing}",
                details={"dataset": spec.name, "missing_columns": missing},
            )

        if spec.has_source and len(working) > 0:
            normalized_sources: list[str | None] = []
            mismatched: set[str] = set()
            for raw_val in working["source"].tolist():
                if _is_null(raw_val):
                    normalized_sources.append(clean_source)
                    continue
                stripped = str(raw_val).strip()
                if not stripped:
                    normalized_sources.append(None)
                    continue
                if clean_source is not None and stripped != clean_source:
                    mismatched.add(stripped)
                normalized_sources.append(stripped)

            if mismatched:
                raise QuantError(
                    code=CFG_INVALID,
                    message=(
                        f"dataset {spec.name!r} source argument {clean_source!r} disagrees "
                        f"with df['source'] values {sorted(mismatched)}"
                    ),
                    details={
                        "dataset": spec.name,
                        "expected_source": clean_source,
                        "found_sources": sorted(mismatched),
                    },
                )

            invalid_count = sum(1 for v in normalized_sources if v is None)
            if invalid_count > 0:
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"dataset {spec.name!r} requires non-empty source values",
                    details={"dataset": spec.name, "invalid_count": invalid_count},
                )
            working["source"] = normalized_sources

        # Round-trip through Arrow schema to enforce exact column order and types.
        table = _df_to_arrow_table(working[spec.columns], spec.schema)
        if spec.name == "quality_log":
            return _quality_log_arrow_to_df(table), clean_source
        return _arrow_to_df(table), clean_source

    def _should_forbid_cross_source_mix(
        self,
        spec: DatasetSpec,
        forbid_cross_source_mix: bool,
    ) -> bool:
        if spec.name in _DEFAULT_FORBID_CROSS_SOURCE_MIX_DATASETS or forbid_cross_source_mix:
            return True
        if self._sources_config is not None and spec.name in self._sources_config.datasets:
            return self._sources_config.datasets[spec.name].forbid_cross_source_mix
        return False

    def _check_cross_source_mix(self, spec: DatasetSpec, incoming: pd.DataFrame) -> None:
        """Reject writes that mix different sources for the same instrument_id."""
        if not spec.has_source or spec.instrument_column is None:
            return
        inst_col = spec.instrument_column

        incoming_sources: dict[str, set[str]] = {}
        for inst, src in zip(
            incoming[inst_col].tolist(),
            incoming["source"].tolist(),
            strict=True,
        ):
            inst_key = _coerce_optional_str(inst)
            src_val = _coerce_optional_str(src)
            if inst_key is None or src_val is None:
                continue
            incoming_sources.setdefault(inst_key, set()).add(src_val)

        in_batch_conflicts = {
            inst: sorted(srcs) for inst, srcs in incoming_sources.items() if len(srcs) > 1
        }
        if in_batch_conflicts:
            raise QuantError(
                code=DATA_ADJ_SOURCE_MIXED,
                message=(
                    f"dataset {spec.name!r} incoming batch mixes multiple sources for "
                    f"{len(in_batch_conflicts)} instrument(s)"
                ),
                details={"dataset": spec.name, "conflicts": in_batch_conflicts},
            )

        existing_files = self.canonical_files(spec.name)
        if not existing_files:
            return

        existing_sources: dict[str, set[str]] = {}
        for path in existing_files:
            tbl = pq.read_table(path, columns=[inst_col, "source"])
            for inst, src in zip(
                tbl.column(inst_col).to_pylist(),
                tbl.column("source").to_pylist(),
                strict=True,
            ):
                if inst is None or src is None:
                    continue
                inst_str = str(inst)
                if inst_str in incoming_sources:
                    existing_sources.setdefault(inst_str, set()).add(str(src))

        conflicts: dict[str, dict[str, list[str]]] = {}
        for inst, inc_srcs in incoming_sources.items():
            prev_srcs = existing_sources.get(inst)
            if prev_srcs and (prev_srcs | inc_srcs) != prev_srcs:
                conflicts[inst] = {
                    "existing_sources": sorted(prev_srcs),
                    "incoming_sources": sorted(inc_srcs),
                }

        if conflicts:
            raise QuantError(
                code=DATA_ADJ_SOURCE_MIXED,
                message=(
                    f"refusing to mix cross-source {spec.name!r} history for "
                    f"{len(conflicts)} instrument(s): {sorted(conflicts)[:5]}"
                ),
                details={"dataset": spec.name, "conflicts": conflicts},
            )

    def _merge_and_write_file(
        self,
        spec: DatasetSpec,
        target: Path,
        incoming_part: pd.DataFrame,
        *,
        explicit_is_fallback: bool | None,
        configured_primary: str | None,
        effective_source: str | None,
        now: datetime,
        already_bumped_keys: set[tuple[str, str]],
    ) -> _FileMergeOutcome:
        """Merge ``incoming_part`` into ``target`` enforcing per-row merge iron laws."""
        existing_df = _empty_df_for_spec(spec)
        existing_rows: list[dict[str, Any]] = []
        if target.is_file():
            if spec.name == "financial_pit":
                _validate_financial_pit_file_full(target)
                raw_existing = _read_parquet_strict(target, dataset="financial_pit")
                unified_existing, overflow_u64 = _unify_financial_pit_arrow_tables(
                    [(target, raw_existing)], spec=spec
                )
                existing_df = _financial_arrow_to_df(
                    unified_existing, overflow_uint64=overflow_u64
                )
            else:
                existing_df = _arrow_to_df(pq.read_table(target))
            existing_rows = [
                {str(k): v for k, v in rec.items()}
                for rec in existing_df[spec.columns].to_dict(orient="records")
            ]

        merged_by_key: dict[tuple[Any, ...], dict[str, Any]] = {
            _row_key(row, spec.key_columns): row for row in existing_rows
        }

        skipped_existing = 0
        fallback_sources: set[str] = set()

        def _is_primary_row(row_src: str | None) -> bool:
            if explicit_is_fallback is True:
                return False
            if configured_primary is not None:
                if spec.has_source:
                    return row_src == configured_primary
                if effective_source is not None:
                    return effective_source == configured_primary
            return True

        # Deduplicate incoming batch on business key, preferring primary over fallback rows.
        deduped_incoming: dict[tuple[Any, ...], dict[str, Any]] = {}
        for raw_row in incoming_part[spec.columns].to_dict(orient="records"):
            row = {str(k): v for k, v in raw_row.items()}
            key = _row_key(row, spec.key_columns)
            prev = deduped_incoming.get(key)
            if prev is None:
                deduped_incoming[key] = row
                continue

            if spec.has_source and configured_primary is not None:
                prev_src = _coerce_optional_str(prev.get("source"))
                curr_src = _coerce_optional_str(row.get("source"))
                prev_prim = _is_primary_row(prev_src)
                curr_prim = _is_primary_row(curr_src)
                if prev_prim and not curr_prim:
                    skipped_existing += 1
                    if curr_src:
                        fallback_sources.add(curr_src)
                    continue
                if not prev_prim and curr_prim:
                    skipped_existing += 1
                    if prev_src:
                        fallback_sources.add(prev_src)
                    deduped_incoming[key] = row
                    continue
            elif spec.has_source and key in merged_by_key:
                disk_src = _coerce_optional_str(merged_by_key[key].get("source"))
                prev_src = _coerce_optional_str(prev.get("source"))
                curr_src = _coerce_optional_str(row.get("source"))
                if prev_src == disk_src and curr_src != disk_src:
                    skipped_existing += 1
                    if curr_src:
                        fallback_sources.add(curr_src)
                    continue
                if curr_src == disk_src and prev_src != disk_src:
                    skipped_existing += 1
                    if prev_src:
                        fallback_sources.add(prev_src)
                    deduped_incoming[key] = row
                    continue

            if spec.name == "financial_pit" and prev is not None:
                prev_src_fin = _coerce_optional_str(prev.get("source"))
                curr_src_fin = _coerce_optional_str(row.get("source"))
                if prev_src_fin == curr_src_fin:
                    if prefer_incoming_financial_report_type(
                        prev.get("report_type"), row.get("report_type")
                    ):
                        skipped_existing += 1
                        continue
                    if prefer_incoming_financial_report_type(
                        row.get("report_type"), prev.get("report_type")
                    ):
                        deduped_incoming[key] = row
                        continue

            deduped_incoming[key] = row

        value_columns = [c for c in spec.columns if c not in spec.key_columns]
        inserted = 0
        updated = 0
        unchanged = 0
        fallback_inserted = 0
        revisions: list[RevisionRecord] = []
        changed_rows: list[tuple[dict[str, Any] | None, dict[str, Any]]] = []

        for key, new_row in deduped_incoming.items():
            new_src = _coerce_optional_str(new_row.get("source")) if spec.has_source else None
            old_row = merged_by_key.get(key)
            if old_row is None:
                merged_by_key[key] = new_row
                inserted += 1
                changed_rows.append((None, new_row))
                if not _is_primary_row(new_src):
                    fallback_inserted += 1
                    fallback_sources.add(new_src or effective_source or "unknown")
                continue

            # Determine per-row whether incoming row is allowed to update existing row.
            row_is_fallback: bool
            if explicit_is_fallback is True:
                row_is_fallback = True
            elif configured_primary is not None and spec.has_source:
                row_is_fallback = new_src != configured_primary
            elif spec.has_source:
                old_src = _coerce_optional_str(old_row.get("source"))
                if new_src == old_src:
                    row_is_fallback = False
                elif explicit_is_fallback is False:
                    raise QuantError(
                        code=CFG_INVALID,
                        message=(
                            f"cannot overwrite existing {spec.name!r} row from source {old_src!r} "
                            f"with source {new_src!r} without sources_config primary precedence"
                        ),
                        details={
                            "dataset": spec.name,
                            "existing_source": old_src,
                            "incoming_source": new_src,
                        },
                    )
                else:
                    row_is_fallback = True
            elif configured_primary is not None and effective_source is not None:
                row_is_fallback = effective_source != configured_primary
            else:
                row_is_fallback = False

            if row_is_fallback:
                skipped_existing += 1
                fallback_sources.add(new_src or effective_source or "unknown")
                continue

            if spec.name == "financial_pit" and spec.has_source:
                old_src = _coerce_optional_str(old_row.get("source"))
                if old_src == new_src:
                    if prefer_incoming_financial_report_type(
                        old_row.get("report_type"), new_row.get("report_type")
                    ):
                        skipped_existing += 1
                        continue

            changed_fields = [
                col
                for col in value_columns
                if not _values_equal(old_row[col], new_row[col])
            ]
            if not changed_fields:
                unchanged += 1
                continue

            rev_inst = _extract_revision_instrument(spec, new_row)
            rev_date = _extract_revision_date(spec, new_row)
            rev_source = new_src or effective_source or "primary"
            for col in changed_fields:
                revisions.append(
                    RevisionRecord(
                        logged_at=now,
                        dataset=spec.name,
                        instrument_id=rev_inst,
                        trade_date=rev_date,
                        field=col,
                        old_value=_format_rev_value(old_row[col]),
                        new_value=_format_rev_value(new_row[col]),
                        source=rev_source,
                    )
                )
            merged_by_key[key] = new_row
            changed_rows.append((old_row, new_row))
            updated += 1

        wrote_file = False
        if inserted > 0 or updated > 0 or not target.is_file():
            merged_df = pd.DataFrame(list(merged_by_key.values()), columns=spec.columns)
            merged_df = _sort_df(merged_df, spec.sort_columns)
            tmp_target = prepare_parquet_temp(
                _df_to_arrow_table(merged_df, spec.schema),
                target,
            )
            try:
                if inserted > 0 or updated > 0:
                    affected_keys = self._compute_affected_generation_keys(
                        spec,
                        target,
                        existing_df,
                        merged_df,
                        changed_rows,
                    )
                    keys_to_bump = affected_keys - already_bumped_keys
                    if keys_to_bump:
                        self._bump_generations_unlocked(
                            keys_to_bump,
                            dataset=spec.name,
                            now=now,
                        )
                        already_bumped_keys.update(keys_to_bump)
                publish_parquet_temp(tmp_target, target, publish_root=self.root)
            except BaseException:
                if tmp_target.exists():
                    tmp_target.unlink(missing_ok=True)
                raise
            wrote_file = True

        return _FileMergeOutcome(
            inserted=inserted,
            updated=updated,
            unchanged=unchanged,
            skipped_existing=skipped_existing,
            fallback_inserted=fallback_inserted,
            fallback_sources=frozenset(fallback_sources),
            revisions=revisions,
            wrote_file=wrote_file,
        )

    # ------------------------------------------------------------------
    # Canonical Generation registry & §2.2 invalidation matrix
    # ------------------------------------------------------------------

    def validate_generation_registry(self) -> None:
        """Read-only whole-store validation of ``canonical_generations.parquet``."""
        with store_workflow(self.root):
            self._validate_generation_registry_unlocked()

    def _validate_generation_registry_unlocked(self) -> dict[tuple[str, str], dict[str, Any]]:
        gen_path = self.canonical_path("canonical_generations")
        if gen_path.is_file():
            table = _read_parquet_strict(gen_path, dataset="canonical_generations")
            return _validate_and_load_generation_registry_table(table)

        qlog_path = self.canonical_path("quality_log")
        if qlog_path.is_file():
            qlog_table = _read_parquet_strict(qlog_path, dataset="quality_log")
            validate_quality_log_evidence_columns(qlog_table)
            if "data_generation" in qlog_table.column_names:
                gen_col = qlog_table.column("data_generation")
                if gen_col.null_count < len(gen_col):
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            "canonical_generations.parquet is missing while quality_log "
                            "contains non-NULL data_generation evidence"
                        ),
                        details={
                            "dataset": "canonical_generations",
                            "path": str(gen_path),
                            "non_null_evidence_rows": int(len(gen_col) - gen_col.null_count),
                        },
                    )
        return {}

    def current_generation(self, scope: QualityScope, trade_date: date) -> int:
        """Return authoritative current generation from ``canonical_generations.parquet``."""
        if scope not in _VALID_QUALITY_SCOPES:
            raise QuantError(
                code=CFG_INVALID,
                message=f"invalid generation scope: {scope!r}",
                details={"scope": scope, "valid_scopes": sorted(_VALID_QUALITY_SCOPES)},
            )
        if not isinstance(trade_date, date) or isinstance(trade_date, datetime):
            raise QuantError(
                code=CFG_INVALID,
                message=f"trade_date must be datetime.date, got {trade_date!r}",
                details={"trade_date": repr(trade_date)},
            )
        with store_workflow(self.root):
            rows_by_key = self._validate_generation_registry_unlocked()
            key = (
                _FINANCIAL_GENERATION_KEY
                if scope == "financial_pit"
                else trade_date.isoformat()
            )
            row = rows_by_key.get((scope, key))
            return int(row["generation"]) if row is not None else 0

    def observed_market_dates(self) -> tuple[date, ...]:
        """Return sorted ascending dates with market canonical rows or market QA evidence."""
        with store_workflow(self.root):
            return tuple(sorted(self._observed_market_dates_set_unlocked()))

    def _observed_market_dates_set_unlocked(self) -> set[date]:
        dates: set[date] = set()
        for ds in _MARKET_OBSERVED_TRADE_DATE_DATASETS:
            for path in self.canonical_files(ds):
                tbl = pq.read_table(path, columns=["trade_date"])
                for val in tbl.column("trade_date").to_pylist():
                    d = _coerce_optional_date(val)
                    if d is not None:
                        dates.add(d)
        for path in self.canonical_files("dividend"):
            tbl = pq.read_table(path, columns=["ex_date"])
            for val in tbl.column("ex_date").to_pylist():
                d = _coerce_optional_date(val)
                if d is not None:
                    dates.add(d)
        qlog_path = self.canonical_path("quality_log")
        if qlog_path.is_file():
            qlog_df = _quality_log_arrow_to_df(
                _read_parquet_strict(qlog_path, dataset="quality_log")
            )
            for row in qlog_df.to_dict(orient="records"):
                if row.get("scope") == "market":
                    d = _coerce_optional_date(row.get("trade_date"))
                    if d is not None:
                        dates.add(d)
        return dates

    def _read_trade_cal_states_unlocked(self) -> dict[date, str]:
        cal_path = self.canonical_path("trade_cal")
        if not cal_path.is_file():
            return {}
        tbl = pq.read_table(cal_path, columns=["trade_date", "is_open"])
        return _aggregate_trade_cal_states(_arrow_to_df(tbl))

    def _read_daily_distinct_counts_unlocked(
        self,
        *,
        override_target: Path | None = None,
        override_df: pd.DataFrame | None = None,
    ) -> dict[date, int]:
        insts_by_date: dict[date, set[str]] = {}
        override_resolved = override_target.resolve() if override_target is not None else None
        for path in self.canonical_files("daily"):
            if override_resolved is not None and path.resolve() == override_resolved:
                continue
            tbl = pq.read_table(path, columns=["trade_date", "instrument_id"])
            for d_val, inst_val in zip(
                tbl.column("trade_date").to_pylist(),
                tbl.column("instrument_id").to_pylist(),
                strict=True,
            ):
                d = _coerce_optional_date(d_val)
                if d is not None and inst_val is not None:
                    insts_by_date.setdefault(d, set()).add(str(inst_val))
        if override_df is not None and not override_df.empty:
            for d_val, inst_val in zip(
                override_df["trade_date"].tolist(),
                override_df["instrument_id"].tolist(),
                strict=True,
            ):
                d = _coerce_optional_date(d_val)
                if d is not None and not _is_null(inst_val):
                    insts_by_date.setdefault(d, set()).add(str(inst_val))
        return {d: len(insts) for d, insts in insts_by_date.items() if insts}

    def _read_dataset_dates_by_instrument_unlocked(
        self,
        dataset: str,
        instruments: set[str],
    ) -> dict[str, set[date]]:
        dates_by_inst: dict[str, set[date]] = {inst: set() for inst in instruments}
        if not instruments:
            return dates_by_inst
        for path in self.canonical_files(dataset):
            tbl = pq.read_table(path, columns=["trade_date", "instrument_id"])
            for d_val, inst_val in zip(
                tbl.column("trade_date").to_pylist(),
                tbl.column("instrument_id").to_pylist(),
                strict=True,
            ):
                if inst_val is None:
                    continue
                inst_str = str(inst_val)
                if inst_str not in dates_by_inst:
                    continue
                d = _coerce_optional_date(d_val)
                if d is not None:
                    dates_by_inst[inst_str].add(d)
        return dates_by_inst

    def _market_calendar_gap_dependents_unlocked(
        self, changed_days: set[date], cal_states: dict[date, str]
    ) -> set[date]:
        daily = [str(path) for path in self.canonical_files("daily")]
        if not changed_days or not daily:
            return set()
        closed = [day for day, state in cal_states.items() if state == "closed"]
        events = [str(path) for path in self.canonical_files("dividend")]
        with duckdb.connect() as con:
            con.execute(
                f"""
                CREATE TEMP TABLE affected_edges AS
                WITH traded AS (
                    SELECT instrument_id, trade_date,
                           LEAD(trade_date) OVER (
                               PARTITION BY instrument_id ORDER BY trade_date
                           ) AS next_traded
                    FROM read_parquet(?)
                    WHERE ({TRADED_DAILY_BAR_SQL})
                      AND trade_date NOT IN (SELECT UNNEST(?::DATE[]))
                )
                SELECT t.instrument_id, d.day, t.next_traded
                FROM traded t JOIN UNNEST(?::DATE[]) d(day)
                  ON t.trade_date <= d.day AND (t.next_traded IS NULL OR t.next_traded > d.day)
                """,
                [daily, closed, sorted(changed_days)],
            )
            bumped = {
                day
                for (day,) in con.execute(
                    "SELECT DISTINCT next_traded FROM affected_edges WHERE next_traded IS NOT NULL"
                ).fetchall()
            }
            if events:
                bumped.update(
                    day
                    for (day,) in con.execute(
                        """
                    SELECT DISTINCT e.ex_date FROM read_parquet(?) e JOIN affected_edges t
                      ON e.instrument_id = t.instrument_id AND e.ex_date > t.day
                     AND (t.next_traded IS NULL OR e.ex_date <= t.next_traded)
                    """,
                        [events],
                    ).fetchall()
                )
        return bumped

    def _market_transition_dependents_unlocked(
        self, changed_by_inst: dict[str, set[date]], *, dividend_changed: bool = False
    ) -> set[date]:
        daily = [str(path) for path in self.canonical_files("daily")]
        if not changed_by_inst or not daily:
            return set()
        changes = pd.DataFrame(
            [(inst, day) for inst, dates in changed_by_inst.items() for day in dates],
            columns=["instrument_id", "trade_date"],
        )
        events = [str(path) for path in self.canonical_files("dividend")]
        closed = [
            d for d, state in self._read_trade_cal_states_unlocked().items() if state == "closed"
        ]
        with duckdb.connect() as con:
            con.register("changed_rows", changes)
            con.execute(
                f"""
                CREATE TEMP TABLE steps AS
                WITH changes AS (
                    SELECT instrument_id, CAST(trade_date AS DATE) AS trade_date
                    FROM changed_rows
                ),
                traded AS (
                    SELECT instrument_id, trade_date
                    FROM read_parquet(?)
                    WHERE ({TRADED_DAILY_BAR_SQL})
                      AND trade_date >= (SELECT MIN(trade_date) FROM changes)
                      AND instrument_id IN (SELECT instrument_id FROM changes)
                      AND trade_date NOT IN (SELECT UNNEST(?::DATE[]))
                )
                SELECT c.*, t.trade_date AS next_traded
                FROM changes c ASOF LEFT JOIN traded t
                  ON c.instrument_id = t.instrument_id AND c.trade_date < t.trade_date
                WHERE NOT ? OR NOT EXISTS (
                    SELECT 1 FROM traded a
                    WHERE a.instrument_id = c.instrument_id AND a.trade_date = c.trade_date
                )
                """,
                [daily, closed, dividend_changed],
            )
            bumped = {
                day
                for (day,) in con.execute(
                    "SELECT DISTINCT next_traded FROM steps WHERE next_traded IS NOT NULL"
                ).fetchall()
            }
            if events:
                bumped.update(
                    day
                    for (day,) in con.execute(
                        """
                    SELECT DISTINCT e.ex_date FROM read_parquet(?) e JOIN steps s
                      ON e.instrument_id = s.instrument_id AND e.ex_date > s.trade_date
                     AND (s.next_traded IS NULL OR e.ex_date <= s.next_traded)
                    """,
                        [events],
                    ).fetchall()
                )
        return bumped

    def _compute_affected_generation_keys(
        self,
        spec: DatasetSpec,
        target: Path,
        existing_df: pd.DataFrame,
        merged_df: pd.DataFrame,
        changed_rows: Sequence[tuple[dict[str, Any] | None, dict[str, Any]]],
    ) -> set[tuple[str, str]]:
        if not changed_rows:
            return set()
        if spec.name in _NO_GENERATION_DATASETS:
            return set()
        if spec.name == "financial_pit":
            return {("financial_pit", _FINANCIAL_GENERATION_KEY)}

        if spec.name == "stock_basic":
            dates = self._read_daily_distinct_counts_unlocked()
            return {
                ("market", d.isoformat())
                for old, new in changed_rows
                if old is None or old["list_date"] != new["list_date"]
                for row in (old, new)
                if row is not None
                and (d := _coerce_optional_date(row["list_date"])) in dates
                and d is not None
            }

        if spec.name in _DAY_ONLY_MARKET_DATASETS:
            day_only_dates: set[date] = set()
            for _, new_row in changed_rows:
                d = _coerce_optional_date(new_row.get("trade_date"))
                if d is not None:
                    day_only_dates.add(d)
            if spec.name == "suspend":
                changed = {
                    (str(row["instrument_id"]), _coerce_optional_date(row["trade_date"]))
                    for _, row in changed_rows
                }
                gap_events: dict[str, set[date]] = {}
                for path in self.canonical_files("dividend"):
                    events = pq.read_table(path, columns=["instrument_id", "ex_date"])
                    for row in events.to_pylist():
                        inst, day = row["instrument_id"], row["ex_date"]
                        if day is not None and (inst, day) in changed:
                            gap_events.setdefault(inst, set()).add(day)
                day_only_dates.update(self._market_transition_dependents_unlocked(gap_events))
            return {("market", d.isoformat()) for d in day_only_dates}

        if spec.name == "dividend":
            div_changes: dict[str, set[date]] = {}
            for old_row, new_row in changed_rows:
                for row in (old_row, new_row):
                    if row is not None and (ex_date := _coerce_optional_date(row["ex_date"])):
                        div_changes.setdefault(str(row["instrument_id"]), set()).add(ex_date)
            div_dates = {day for days in div_changes.values() for day in days}
            div_dates.update(
                self._market_transition_dependents_unlocked(div_changes, dividend_changed=True)
            )
            return {("market", d.isoformat()) for d in div_dates}

        if spec.name == "trade_cal":
            pre_cal = _aggregate_trade_cal_states(existing_df)
            post_cal = _aggregate_trade_cal_states(merged_df)
            touched: set[date] = set()
            for _, new_row in changed_rows:
                d = _coerce_optional_date(new_row.get("trade_date"))
                if d is not None:
                    touched.add(d)
            effective_changed = {
                d for d in touched if pre_cal.get(d, "missing") != post_cal.get(d, "missing")
            }
            if not effective_changed:
                return set()
            bumped = set(effective_changed)
            min_d = min(effective_changed)
            observed = self._observed_market_dates_set_unlocked()
            future_targets = [t for t in observed if t > min_d]
            if future_targets:
                daily_counts = self._read_daily_distinct_counts_unlocked()
                for t in future_targets:
                    pre_in = _trailing_five_coverage_inputs(t, pre_cal, daily_counts)
                    post_in = _trailing_five_coverage_inputs(t, post_cal, daily_counts)
                    if pre_in != post_in:
                        bumped.add(t)

                def gap_open(d: date, states: dict[date, str]) -> bool:
                    return states.get(d) == "open" or (
                        d in daily_counts and states.get(d) != "closed"
                    )

                gap_days = {
                    d for d in effective_changed if gap_open(d, pre_cal) != gap_open(d, post_cal)
                }
                if gap_days:
                    for states in (pre_cal, post_cal):
                        bumped.update(
                            self._market_calendar_gap_dependents_unlocked(gap_days, states)
                        )
            return {("market", d.isoformat()) for d in bumped}

        if spec.name in ("daily", "adj_factor"):
            changed_dates: set[date] = set()
            changed_by_inst: dict[str, set[date]] = {}
            for _, new_row in changed_rows:
                d = _coerce_optional_date(new_row.get("trade_date"))
                inst = new_row.get("instrument_id")
                if d is not None:
                    changed_dates.add(d)
                    if not _is_null(inst):
                        changed_by_inst.setdefault(str(inst), set()).add(d)
            if not changed_dates:
                return set()

            bumped = set(changed_dates)
            min_d = min(changed_dates)
            observed = self._observed_market_dates_set_unlocked()
            future_targets = [t for t in observed if t > min_d]
            if future_targets:
                cal_states = self._read_trade_cal_states_unlocked()
                pre_daily = self._read_daily_distinct_counts_unlocked()
                post_daily = (
                    self._read_daily_distinct_counts_unlocked(
                        override_target=target,
                        override_df=merged_df,
                    )
                    if spec.name == "daily"
                    else pre_daily
                )
                for t in future_targets:
                    pre_in = _trailing_five_coverage_inputs(t, cal_states, pre_daily)
                    post_in = _trailing_five_coverage_inputs(t, cal_states, post_daily)
                    window_dates = {x for x, _ in pre_in} | {x for x, _ in post_in}
                    if pre_in != post_in or (changed_dates & window_dates):
                        bumped.add(t)
                affected = {
                    inst: open_changes
                    for inst, dates in changed_by_inst.items()
                    if (open_changes := {d for d in dates if cal_states.get(d) != "closed"})
                }
                bumped.update(self._market_transition_dependents_unlocked(affected))

                if spec.name == "daily":
                    new_gap_days = {
                        d
                        for d in pre_daily.keys() ^ post_daily.keys()
                        if cal_states.get(d) not in {"open", "closed"}
                    }
                    if new_gap_days:
                        bumped.update(
                            self._market_calendar_gap_dependents_unlocked(new_gap_days, cal_states)
                        )

            return {("market", d.isoformat()) for d in bumped}

        return set()

    def _bump_generations_unlocked(
        self,
        keys: set[tuple[str, str]],
        *,
        dataset: str,
        now: datetime,
    ) -> None:
        if not keys:
            return
        rows_by_key = self._validate_generation_registry_unlocked()
        for sc, ky in sorted(keys):
            existing = rows_by_key.get((sc, ky))
            prev_gen = int(existing["generation"]) if existing is not None else 0
            if prev_gen >= INT64_MAX:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=(
                        f"canonical_generations.generation overflow for ({sc!r}, {ky!r})"
                    ),
                    details={"dataset": "canonical_generations", "scope": sc, "key": ky},
                )
            rows_by_key[(sc, ky)] = {
                "scope": sc,
                "key": ky,
                "generation": prev_gen + 1,
                "updated_at": now,
                "last_dataset": dataset,
                "last_reason": _CANONICAL_GENERATION_REASON,
            }

        gen_spec = self.get_spec("canonical_generations")
        gen_df = pd.DataFrame(list(rows_by_key.values()), columns=gen_spec.columns)
        gen_df = _sort_df(gen_df, gen_spec.sort_columns)
        _atomic_write_parquet(
            _df_to_arrow_table(gen_df, gen_spec.schema),
            self.canonical_path("canonical_generations"),
            publish_root=self.root,
        )
        self.refresh_views(["canonical_generations"])

    def write_canonical(
        self,
        dataset: str,
        df: pd.DataFrame,
        *,
        source: str | None = None,
        is_fallback: bool | None = None,
        forbid_cross_source_mix: bool = False,
    ) -> MergeResult:
        """Write and merge a DataFrame into the canonical Parquet layer (p1 §2.4)."""
        spec = self.get_spec(dataset)
        if spec.name in _NON_WRITABLE_CANONICAL_DATASETS:
            raise QuantError(
                code=CFG_INVALID,
                message=f"direct write_canonical is forbidden for {spec.name!r}",
                details={"dataset": spec.name},
            )

        with store_workflow(self.root):
            return self._write_canonical_unlocked(
                spec,
                df,
                source=source,
                is_fallback=is_fallback,
                forbid_cross_source_mix=forbid_cross_source_mix,
            )

    def _write_canonical_unlocked(
        self,
        spec: DatasetSpec,
        df: pd.DataFrame,
        *,
        source: str | None = None,
        is_fallback: bool | None = None,
        forbid_cross_source_mix: bool = False,
    ) -> MergeResult:

        incoming, clean_source = self._prepare_canonical_df(spec, df, source=source)
        validate_modern_canonical(self.root, spec.name, incoming)
        effective_source = clean_source
        if effective_source is None and spec.has_source and len(incoming) > 0:
            unique_sources = [str(s) for s in incoming["source"].dropna().unique().tolist()]
            if len(unique_sources) == 1:
                effective_source = unique_sources[0]

        configured_primary = self._configured_primary(spec)
        if (
            configured_primary is not None
            and is_fallback is False
            and effective_source is not None
            and effective_source != configured_primary
        ):
            raise QuantError(
                code=CFG_INVALID,
                message=(
                    f"explicit is_fallback=False conflicts with configured primary "
                    f"{configured_primary!r} for dataset {spec.name!r} "
                    f"(got source {effective_source!r})"
                ),
                details={
                    "dataset": spec.name,
                    "configured_primary": configured_primary,
                    "incoming_source": effective_source,
                },
            )

        default_is_fallback = (
            is_fallback
            if is_fallback is not None
            else (
                configured_primary is not None
                and effective_source is not None
                and effective_source != configured_primary
            )
        )
        if len(incoming) == 0:
            return MergeResult(
                dataset=spec.name,
                source=effective_source,
                is_fallback=default_is_fallback,
            )

        if self._should_forbid_cross_source_mix(spec, forbid_cross_source_mix):
            self._check_cross_source_mix(spec, incoming)

        partition_batches: list[tuple[Path, pd.DataFrame]] = []
        if spec.partitioned_by_year:
            assert spec.date_column is not None
            date_col = spec.date_column
            if incoming[date_col].isna().any():
                raise QuantError(
                    code=CFG_INVALID,
                    message=f"dataset {spec.name!r} has null values in partition key {date_col!r}",
                    details={"dataset": spec.name, "date_column": date_col},
                )
            years = [d.year for d in incoming[date_col]]
            incoming_with_year = incoming.assign(_partition_year=years)
            for yr in sorted(set(years)):
                part_df = incoming_with_year.loc[
                    incoming_with_year["_partition_year"] == yr
                ].drop(columns=["_partition_year"])
                partition_batches.append((self.canonical_path(spec.name, year=yr), part_df))
        else:
            partition_batches.append((self.canonical_path(spec.name), incoming))

        # Pre-validate ALL overwritten existing target partitions BEFORE any
        # generation pre-bump or partition replace occurs (multi-year atomicity).
        if spec.name == "financial_pit":
            for target, _part_df in partition_batches:
                if target.is_file():
                    _validate_financial_pit_file_full(target)
                    _unify_financial_pit_arrow_tables(
                        [(target, _read_parquet_strict(target, dataset="financial_pit"))],
                        spec=spec,
                    )

        now = datetime.now(UTC)
        total_inserted = 0
        total_updated = 0
        total_unchanged = 0
        total_skipped = 0
        total_fallback_inserted = 0
        all_fallback_sources: set[str] = set()
        all_revisions: list[RevisionRecord] = []
        partitions_written: list[Path] = []
        already_bumped_keys: set[tuple[str, str]] = set()

        for target, part_df in partition_batches:
            outcome = self._merge_and_write_file(
                spec,
                target,
                part_df,
                explicit_is_fallback=is_fallback,
                configured_primary=configured_primary,
                effective_source=effective_source,
                now=now,
                already_bumped_keys=already_bumped_keys,
            )
            total_inserted += outcome.inserted
            total_updated += outcome.updated
            total_unchanged += outcome.unchanged
            total_skipped += outcome.skipped_existing
            total_fallback_inserted += outcome.fallback_inserted
            all_fallback_sources.update(outcome.fallback_sources)
            all_revisions.extend(outcome.revisions)
            if outcome.wrote_file:
                partitions_written.append(target)

        if all_revisions:
            self.append_revisions_log(all_revisions)

        if total_fallback_inserted > 0 or total_skipped > 0:
            src_label = (
                ", ".join(sorted(all_fallback_sources))
                or effective_source
                or "unknown"
            )
            logger.warning(
                "Fallback source %r degraded merge for dataset %r: "
                "filled %d missing row(s), skipped %d existing row(s)",
                src_label,
                spec.name,
                total_fallback_inserted,
                total_skipped,
            )

        if partitions_written:
            if spec.name == "financial_pit":
                # Defer full-table view binding/validation until explicit query/refresh.
                self._invalidate_view("financial_pit")
            else:
                self.refresh_views([spec.name])

        result_is_fallback = default_is_fallback or (
            (total_fallback_inserted > 0 or total_skipped > 0)
            and total_updated == 0
            and total_inserted == total_fallback_inserted
        )
        bumped_market_dates = tuple(
            sorted(
                date.fromisoformat(ky)
                for sc, ky in already_bumped_keys
                if sc == "market"
            )
        )
        financial_generation_changed = (
            "financial_pit",
            _FINANCIAL_GENERATION_KEY,
        ) in already_bumped_keys
        return MergeResult(
            dataset=spec.name,
            source=effective_source,
            is_fallback=result_is_fallback,
            input_rows=len(incoming),
            inserted_rows=total_inserted,
            updated_rows=total_updated,
            unchanged_rows=total_unchanged,
            skipped_existing_rows=total_skipped,
            revisions_logged=len(all_revisions),
            partitions_written=partitions_written,
            bumped_market_dates=bumped_market_dates,
            financial_generation_changed=financial_generation_changed,
        )

    def read_canonical(
        self,
        dataset: str,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        instrument_ids: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """Read canonical Parquet data with optional year-partition pruning and filters."""
        spec = self.get_spec(dataset)
        with store_workflow(self.root):
            if spec.name == "canonical_generations":
                self._validate_generation_registry_unlocked()
            if spec.name == "financial_pit":
                result = self._read_financial_pit_canonical_unlocked(
                    start_date=start_date,
                    end_date=end_date,
                    instrument_ids=instrument_ids,
                )
                validate_modern_canonical(self.root, spec.name, result)
                return result
            files = self.canonical_files(dataset, start_date=start_date, end_date=end_date)
            if not files:
                return _empty_df_for_spec(spec)

            if spec.name == "quality_log":
                raw_table = _read_parquet_strict(files[0], dataset="quality_log")
                df = _quality_log_arrow_to_df(raw_table)
            else:
                if (
                    instrument_ids is not None
                    and spec.instrument_column is not None
                    and modern_scope(self.root) is not None
                ):
                    filters = [(spec.instrument_column, "in", list(instrument_ids))]
                    tables = [pq.read_table(path, filters=filters) for path in files]
                else:
                    tables = [pq.read_table(path) for path in files]
                combined = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
                df = _arrow_to_df(combined)
                validate_modern_canonical(self.root, spec.name, df)

            if spec.date_column is not None and (
                start_date is not None or end_date is not None
            ):
                col = df[spec.date_column]
                mask = pd.Series(True, index=df.index)
                if start_date is not None:
                    mask &= col.map(lambda v: v is not None and v >= start_date)
                if end_date is not None:
                    mask &= col.map(lambda v: v is not None and v <= end_date)
                df = df.loc[mask]

            if instrument_ids is not None and spec.instrument_column is not None:
                allowed = set(instrument_ids)
                df = df.loc[df[spec.instrument_column].isin(allowed)]

            return _sort_df(df[spec.columns], spec.sort_columns)

    def _read_financial_pit_participating_arrow(
        self,
        *,
        predicate_cols: Sequence[str],
        row_matches: Any,
    ) -> tuple[pa.Table | None, bool]:
        """Per-file physical-schema-first preflight over ALL standard ``financial_pit`` files.

        Reads only ``predicate_cols`` (never ``update_flag``) to determine participating rows.
        Validates physical integer ``update_flag`` BEFORE reading or concatenating any
        participating file, while leaving non-participating files untouched.
        """
        spec = self.get_spec("financial_pit")
        files = self.canonical_files("financial_pit")
        if not files:
            return None, False

        participating: list[tuple[Path, pa.Table]] = []
        for path in files:
            try:
                schema = pq.read_schema(path)
            except Exception as exc:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=f"unreadable canonical financial_pit Parquet {path}: {exc}",
                    details={
                        "dataset": "financial_pit",
                        "path": str(path),
                        "error": str(exc),
                    },
                ) from exc

            for req_col in predicate_cols:
                if req_col not in schema.names:
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=(
                            f"canonical financial_pit Parquet {path} is missing required "
                            f"filter column {req_col!r}"
                        ),
                        details={
                            "dataset": "financial_pit",
                            "path": str(path),
                            "column": req_col,
                        },
                    )

            try:
                pred_table = pq.read_table(path, columns=list(predicate_cols))
            except Exception as exc:
                raise QuantError(
                    code=DATA_QUALITY_BLOCKER,
                    message=f"unreadable canonical financial_pit Parquet {path}: {exc}",
                    details={
                        "dataset": "financial_pit",
                        "path": str(path),
                        "error": str(exc),
                    },
                ) from exc

            col_values: dict[str, list[Any]] = {}
            for req_col in predicate_cols:
                if req_col in ("report_period_end", "ann_date"):
                    col_values[req_col] = _extract_arrow_dates_strict(
                        pred_table, req_col, path=path
                    )
                else:
                    col_values[req_col] = pred_table.column(req_col).to_pylist()

            matching_indices = [
                idx
                for idx in range(pred_table.num_rows)
                if row_matches(col_values, idx)
            ]
            if not matching_indices:
                continue

            # Physical column type check MUST run before reading/casting/merging update_flag.
            flag_type = (
                schema.field("update_flag").type if "update_flag" in schema.names else None
            )
            validate_financial_update_flag_arrow_type(flag_type, path=path)

            full_table = _read_parquet_strict(path, dataset="financial_pit")
            sliced = (
                full_table
                if len(matching_indices) == full_table.num_rows
                else full_table.take(pa.array(matching_indices, type=pa.int64()))
            )
            participating.append((path, sliced))

        if not participating:
            return None, False
        return _unify_financial_pit_arrow_tables(participating, spec=spec)

    def _read_financial_pit_canonical_unlocked(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        instrument_ids: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        spec = self.get_spec("financial_pit")
        has_date_bound = start_date is not None or end_date is not None
        allowed = set(instrument_ids) if instrument_ids is not None else None
        pred_cols = ["report_period_end"]
        if allowed is not None:
            pred_cols.append("instrument_id")

        def _matches(cols: dict[str, list[Any]], idx: int) -> bool:
            if allowed is not None and cols["instrument_id"][idx] not in allowed:
                return False
            if has_date_bound:
                rpe = cols["report_period_end"][idx]
                if rpe is None:
                    return False
                if start_date is not None and rpe < start_date:
                    return False
                if end_date is not None and rpe > end_date:
                    return False
            return True

        combined, overflow_u64 = self._read_financial_pit_participating_arrow(
            predicate_cols=pred_cols,
            row_matches=_matches,
        )
        if combined is None:
            return _empty_df_for_spec(spec)

        for raw_flag in combined.column("update_flag").to_pylist():
            val_for_check = int(raw_flag) if isinstance(raw_flag, Decimal) else raw_flag
            validate_financial_update_flag_scalar(
                val_for_check,
                error_code=DATA_QUALITY_BLOCKER,
                context={"dataset": "financial_pit", "column": "update_flag"},
            )

        df = _financial_arrow_to_df(combined, overflow_uint64=overflow_u64)
        return _sort_df(df[spec.columns], spec.sort_columns)

    def read_financial_export_candidates(self, as_of_date: date) -> pd.DataFrame:
        """Read ``financial_pit`` export candidate rows for ``as_of_date`` with preflight.

        Participates iff ``(report_period_end IS NULL OR report_period_end <= as_of_date)``
        AND ``(ann_date IS NULL OR ann_date <= as_of_date)``. Validates physical integer
        ``update_flag`` on participating files before merging while preserving raw integer
        values for post-shift validation in ``prepare_qlib_financial_export``.
        """
        spec = self.get_spec("financial_pit")
        validate_date(as_of_date, label="as_of_date")
        cutoff = as_of_date

        def _matches(cols: dict[str, list[Any]], idx: int) -> bool:
            rpe = cols["report_period_end"][idx]
            ann = cols["ann_date"][idx]
            return (rpe is None or rpe <= cutoff) and (ann is None or ann <= cutoff)

        with store_workflow(self.root):
            combined, overflow_u64 = self._read_financial_pit_participating_arrow(
                predicate_cols=("report_period_end", "ann_date"),
                row_matches=_matches,
            )
            if combined is None:
                return _empty_df_for_spec(spec)
            df = _financial_arrow_to_df(combined, overflow_uint64=overflow_u64)
            return _sort_df(df[spec.columns], spec.sort_columns)

    def read_financial_qa_arrow_table(self, as_of_date: date) -> pa.Table:
        """Read participating ``financial_pit`` rows as a lossless Arrow table for Layer 1 QA.

        Participates iff ``(ann_date IS NOT NULL AND ann_date <= as_of_date)`` OR
        ``(ann_date IS NULL AND (report_period_end IS NULL OR report_period_end <= as_of_date))``.
        Does NOT cap ``report_period_end <= as_of_date`` on announced rows so
        ``ann_date <= as_of_date < report_period_end`` reaches the order check.
        """
        spec = self.get_spec("financial_pit")
        validate_date(as_of_date, label="as_of_date")
        cutoff = as_of_date

        def _matches(cols: dict[str, list[Any]], idx: int) -> bool:
            ann = cols["ann_date"][idx]
            if ann is not None:
                return bool(ann <= cutoff)
            rpe = cols["report_period_end"][idx]
            return rpe is None or bool(rpe <= cutoff)

        with store_workflow(self.root):
            combined, _ = self._read_financial_pit_participating_arrow(
                predicate_cols=("report_period_end", "ann_date"),
                row_matches=_matches,
            )
            if combined is None:
                return pa.Table.from_pydict(
                    {fld.name: [] for fld in spec.schema},
                    schema=spec.schema,
                )
            return combined

    def financial_window_has_unchecked_rows(
        self,
        record_date: date,
        effective_as_of: date,
    ) -> bool:
        """Return True iff ``financial_pit`` has announcements or corrupt null-ann rows
        uncovered by an earlier Layer 1 evidence record dated ``record_date`` up through
        ``effective_as_of``.

        Projects ONLY ``(ann_date, report_period_end)`` per standard file so non-participating
        future files with bad ``update_flag`` schema do not break date-window scanning.
        """
        validate_date(record_date, label="record_date")
        validate_date(effective_as_of, label="effective_as_of")
        rec_d = record_date
        eff_d = effective_as_of

        with store_workflow(self.root):
            files = self.canonical_files("financial_pit")
            if not files:
                return False

            ann_dates: list[date | None] = []
            rpe_dates: list[date | None] = []
            for path in files:
                try:
                    schema = pq.read_schema(path)
                except Exception as exc:
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=f"unreadable canonical financial_pit Parquet {path}: {exc}",
                        details={
                            "dataset": "financial_pit",
                            "path": str(path),
                            "error": str(exc),
                        },
                    ) from exc

                for req_col in ("ann_date", "report_period_end"):
                    if req_col not in schema.names:
                        raise QuantError(
                            code=DATA_QUALITY_BLOCKER,
                            message=(
                                f"canonical financial_pit Parquet {path} is missing required "
                                f"column {req_col!r}"
                            ),
                            details={
                                "dataset": "financial_pit",
                                "path": str(path),
                                "column": req_col,
                            },
                        )

                try:
                    part = pq.read_table(path, columns=["ann_date", "report_period_end"])
                except Exception as exc:
                    raise QuantError(
                        code=DATA_QUALITY_BLOCKER,
                        message=f"unreadable canonical financial_pit Parquet {path}: {exc}",
                        details={
                            "dataset": "financial_pit",
                            "path": str(path),
                            "error": str(exc),
                        },
                    ) from exc

                ann_dates.extend(_extract_arrow_dates_strict(part, "ann_date", path=path))
                rpe_dates.extend(
                    _extract_arrow_dates_strict(part, "report_period_end", path=path)
                )

            if not ann_dates:
                return False

            window_table = pa.table(
                {
                    "ann_date": pa.array(ann_dates, type=pa.date32()),
                    "report_period_end": pa.array(rpe_dates, type=pa.date32()),
                }
            )
            con = duckdb.connect(":memory:")
            try:
                con.register("_fin_window", window_table)
                row = con.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM _fin_window
                        WHERE (ann_date > ? AND ann_date <= ?)
                           OR (
                               ann_date IS NULL
                               AND (report_period_end IS NULL OR report_period_end <= ?)
                           )
                    )
                    """,
                    [rec_d, eff_d, eff_d],
                ).fetchone()
            finally:
                con.close()
            return bool(row is not None and row[0])

    # ------------------------------------------------------------------
    # Quality log & revisions log read/write APIs
    # ------------------------------------------------------------------

    def _append_log_df(self, dataset: str, incoming_df: pd.DataFrame) -> Path:
        spec = self.get_spec(dataset)
        target = self.canonical_path(dataset)
        if incoming_df.empty:
            return target

        with store_workflow(self.root):
            if spec.name == "quality_log":
                return self._append_quality_log_df_unlocked(incoming_df)

            prepared, _ = self._prepare_canonical_df(spec, incoming_df)
            if target.is_file():
                existing = _arrow_to_df(pq.read_table(target))
                combined = pd.concat(
                    [existing[spec.columns], prepared[spec.columns]],
                    ignore_index=True,
                )
            else:
                combined = prepared

            combined = _sort_df(combined[spec.columns], spec.sort_columns)
            _atomic_write_parquet(
                _df_to_arrow_table(combined, spec.schema),
                target,
                publish_root=self.root,
            )
            self.refresh_views([dataset])
            return target

    def _append_quality_log_df_unlocked(self, incoming_df: pd.DataFrame) -> Path:
        spec = self.get_spec("quality_log")
        target = self.canonical_path("quality_log")

        # Validate existing file FIRST so corrupt evidence_seq/generation/fingerprint
        # always raises DATA_QUALITY_BLOCKER and never mutates the file.
        existing_df: pd.DataFrame | None = None
        max_existing_seq = 0
        if target.is_file():
            existing_table = _read_parquet_strict(target, dataset="quality_log")
            existing_df = _quality_log_arrow_to_df(existing_table)
            if not existing_df.empty:
                max_existing_seq = int(existing_df["evidence_seq"].max())

        # Caller-supplied evidence_seq is always ignored and freshly allocated from max+1.
        cleaned_incoming = incoming_df.drop(columns=["evidence_seq"], errors="ignore")
        prepared, _ = self._prepare_canonical_df(spec, cleaned_incoming)

        # Run all read-only validations (existing registry + evidence_seq exhaustion)
        # BEFORE creating canonical_generations.parquet or mutating DuckDB views.
        has_non_null_gen = any(
            not _is_null(v) for v in prepared["data_generation"].tolist()
        )
        if has_non_null_gen:
            self._validate_generation_registry_unlocked()

        new_count = len(prepared)
        if max_existing_seq > INT64_MAX - new_count:
            raise QuantError(
                code=DATA_QUALITY_BLOCKER,
                message=(
                    f"quality_log.evidence_seq exhausted: max_seq={max_existing_seq} "
                    f"cannot allocate {new_count} new row(s) within int64"
                ),
                details={
                    "dataset": "quality_log",
                    "max_existing_seq": max_existing_seq,
                    "incoming_rows": new_count,
                },
            )

        # Before writing the first quality evidence row with non-NULL data_generation
        # (including 0), atomically initialize an empty canonical_generations.parquet
        # if absent (no second sentinel file).
        if has_non_null_gen:
            gen_path = self.canonical_path("canonical_generations")
            if not gen_path.is_file():
                gen_spec = self.get_spec("canonical_generations")
                _atomic_write_parquet(
                    _df_to_arrow_table(_empty_df_for_spec(gen_spec), gen_spec.schema),
                    gen_path,
                    publish_root=self.root,
                )
                self.refresh_views(["canonical_generations"])

        prepared = prepared.copy()
        prepared["evidence_seq"] = pd.array(
            [max_existing_seq + i + 1 for i in range(new_count)],
            dtype="int64",
        )

        if existing_df is not None and not existing_df.empty:
            combined = pd.concat(
                [existing_df[spec.columns], prepared[spec.columns]],
                ignore_index=True,
            )
            combined["data_generation"] = pd.array(
                [
                    None if _is_null(v) else int(v)
                    for v in combined["data_generation"].tolist()
                ],
                dtype="Int64",
            )
            combined["evidence_seq"] = pd.array(
                [int(v) for v in combined["evidence_seq"].tolist()],
                dtype="int64",
            )
        else:
            combined = prepared[spec.columns]

        combined = _sort_df(combined[spec.columns], spec.sort_columns)
        _atomic_write_parquet(
            _df_to_arrow_table(combined, spec.schema),
            target,
            publish_root=self.root,
        )
        self.refresh_views(["quality_log"])
        return target

    def append_quality_log(
        self,
        records: QualityLogRecord | Sequence[QualityLogRecord] | pd.DataFrame,
    ) -> Path:
        """Append one or more ``QualityLogRecord`` rows to ``canonical/quality_log.parquet``."""
        if isinstance(records, QualityLogRecord):
            rec_list = [records]
            incoming_df = pd.DataFrame([records.model_dump()])
            incoming_df["data_generation"] = pd.array(
                [records.data_generation],
                dtype="Int64",
            )
        elif isinstance(records, pd.DataFrame):
            incoming_df = records.copy()
        else:
            rec_list = list(records)
            if not rec_list:
                return self.canonical_path("quality_log")
            incoming_df = pd.DataFrame([r.model_dump() for r in rec_list])
            incoming_df["data_generation"] = pd.array(
                [r.data_generation for r in rec_list],
                dtype="Int64",
            )
        return self._append_log_df("quality_log", incoming_df)

    def read_quality_log(
        self,
        *,
        trade_date: date | None = None,
        layer: QualityLayer | None = None,
        scope: QualityScope | None = "market",
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Read ``canonical/quality_log.parquet`` with optional filters.

        Defaults to ``scope="market"`` so market-data callers are isolated from
        ``financial_pit`` quality records. Pass ``scope=None`` to read all scopes.
        """
        df = self.read_canonical(
            "quality_log",
            start_date=trade_date,
            end_date=trade_date,
        )
        if layer is not None and not df.empty:
            df = df.loc[df["layer"] == layer]
        if scope is not None and not df.empty:
            df = df.loc[df["scope"] == scope]
        if latest_only and not df.empty:
            df = (
                df.sort_values(
                    by=["trade_date", "layer", "scope", "checked_at", "evidence_seq"],
                    kind="mergesort",
                )
                .drop_duplicates(subset=["trade_date", "layer", "scope"], keep="last")
                .reset_index(drop=True)
            )
        return df.reset_index(drop=True)

    def read_quality_log_records(
        self,
        *,
        trade_date: date | None = None,
        layer: QualityLayer | None = None,
        scope: QualityScope | None = "market",
        latest_only: bool = False,
    ) -> list[QualityLogRecord]:
        """Read ``canonical/quality_log.parquet`` as validated ``QualityLogRecord`` objects."""
        df = self.read_quality_log(
            trade_date=trade_date,
            layer=layer,
            scope=scope,
            latest_only=latest_only,
        )
        if df.empty:
            return []
        result: list[QualityLogRecord] = []
        for row in df.to_dict(orient="records"):
            cleaned: dict[str, Any] = {}
            for k, v in row.items():
                if k == "evidence_seq":
                    continue
                if _is_null(v):
                    cleaned[str(k)] = None
                elif isinstance(v, numbers.Integral) and not isinstance(v, bool):
                    cleaned[str(k)] = int(v)
                else:
                    cleaned[str(k)] = v
            result.append(QualityLogRecord.model_validate(cleaned))
        return result

    def append_revisions_log(
        self,
        records: Sequence[RevisionRecord | dict[str, Any]] | pd.DataFrame,
    ) -> Path:
        """Append revision audit rows to ``canonical/revisions_log.parquet``."""
        if isinstance(records, pd.DataFrame):
            incoming_df = records.copy()
        else:
            rec_list = list(records)
            if not rec_list:
                return self.canonical_path("revisions_log")
            rows = [
                asdict(item) if isinstance(item, RevisionRecord) else dict(item)
                for item in rec_list
            ]
            incoming_df = pd.DataFrame(rows)
        return self._append_log_df("revisions_log", incoming_df)

    def read_revisions_log(
        self,
        *,
        dataset: str | None = None,
        instrument_id: str | None = None,
        trade_date: date | None = None,
    ) -> pd.DataFrame:
        """Read ``canonical/revisions_log.parquet`` with optional filters."""
        df = self.read_canonical(
            "revisions_log",
            start_date=trade_date,
            end_date=trade_date,
            instrument_ids=[instrument_id] if instrument_id is not None else None,
        )
        if dataset is not None and not df.empty:
            df = df.loc[df["dataset"] == dataset]
        return df.reset_index(drop=True)


__all__ = [
    "CANONICAL_SPECS",
    "CheckpointStatus",
    "DataStore",
    "DatasetSpec",
    "MergeResult",
    "RevisionRecord",
    "SyncCheckpoint",
]
